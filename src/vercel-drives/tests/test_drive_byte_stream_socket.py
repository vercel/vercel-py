"""Socket-level proof that byte-stream uploads make progress before EOF."""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import anyio
import httpx2 as httpx
import pytest

from vercel._internal.core.http import AsyncTransport, SyncTransport
from vercel.drives._internal.api_client import DriveApiClient
from vercel.drives._internal.async_filesystem import DriveFilesystem
from vercel.drives._internal.errors import DriveResponseError
from vercel.drives._internal.filesystem import FilesystemCore
from vercel.drives._internal.fs_api import DriveFilesystemAPI
from vercel.drives._internal.options import DriveCredentials
from vercel.drives._internal.sync_filesystem import SyncDriveFilesystem


@pytest.mark.parametrize("runtime", ["sync", "asyncio", "trio"])
def test_socket_receives_first_chunk_before_source_produces_second(runtime: str) -> None:
    received = threading.Event()
    chunks: list[bytes] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:
            while True:
                size = int(self.rfile.readline().split(b";", 1)[0], 16)
                if not size:
                    self.rfile.readline()
                    break
                chunks.append(self.rfile.read(size))
                self.rfile.read(2)
                received.set()
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    async def credentials() -> DriveCredentials:
        return DriveCredentials("token", "team", "project")

    def make_core(transport: SyncTransport | AsyncTransport) -> FilesystemCore:
        client = DriveApiClient(
            base_url=f"http://127.0.0.1:{server.server_port}",
            credentials_factory=credentials,
            transport=transport,
        )
        return FilesystemCore(
            DriveFilesystemAPI(client, lambda: None, "drive", project_id="project"),
            DriveResponseError,
        )

    class SyncSource:
        count = 0

        def read(self, size: int = -1) -> bytes:
            assert size > 0
            self.count += 1
            if self.count == 2:
                assert received.wait(5)
            return {1: b"first", 2: b"second"}.get(self.count, b"")

    class AsyncSource:
        count = 0

        async def read(self, size: int = -1) -> bytes:
            assert size > 0
            self.count += 1
            if self.count == 2:
                assert await anyio.to_thread.run_sync(received.wait, 5)
            return {1: b"first", 2: b"second"}.get(self.count, b"")

    async def run() -> None:
        async with httpx.AsyncClient(timeout=10, trust_env=False) as client:
            await DriveFilesystem(make_core(AsyncTransport(client))).write_byte_stream(
                "file", AsyncSource()
            )

    try:
        if runtime == "sync":
            with httpx.Client(timeout=10, trust_env=False) as client:
                SyncDriveFilesystem(make_core(SyncTransport(client))).write_byte_stream(
                    "file", SyncSource()
                )
        else:
            anyio.run(run, backend=runtime)
        assert b"".join(chunks) == b"firstsecond"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
