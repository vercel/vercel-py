"""Early responses for Drive's direct file writes."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import cast

import anyio
import anyio.to_thread
import httpx2 as httpx
import pytest

from vercel._internal.core.http import (
    AsyncTransport,
    BaseTransport,
    SyncTransport,
)
from vercel._internal.core.iter_coroutine import iter_coroutine
from vercel.drives._internal.api_client import DriveApiClient
from vercel.drives._internal.async_drive_file import AsyncDriveWriter, open_async_file
from vercel.drives._internal.fs_api import DriveFilesystemAPI
from vercel.drives._internal.fs_errors import (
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
