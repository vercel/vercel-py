"""Regression tests for independently owned asynchronous write requests."""

import threading
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import anyio
import httpx2 as httpx
import pytest
from test_drive_file_handles import AsyncServer, api

from vercel._internal.core.http import AsyncTransport
from vercel.drives._internal.async_drive_file import AsyncDriveWriter, open_async_file
from vercel.drives._internal.drive_file_handles import CHUNK_SIZE
from vercel.drives._internal.errors import DriveResponseError
from vercel.drives._internal.fs_api import DriveFsError


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
@pytest.mark.parametrize("first", [0, 1])
def test_independent_closes_and_inner_scope(backend: str, first: int) -> None:
    async def run() -> None:
        expected_loop = anyio.lowlevel.current_token().native_token
        opened: list[object] = []
        closed: list[object] = []

        class LoopServer(AsyncServer):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                assert anyio.lowlevel.current_token().native_token is expected_loop
                return await super().handle_async_request(request)

        server = LoopServer()
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            writers = [
                open_async_file(fs, f"/{i}", "wb", on_open=opened.append, on_close=closed.append)
                for i in range(2)
            ]
            for writer in writers:
                assert isinstance(writer, AsyncDriveWriter)
                await writer.__aenter__()
                await writer.write(b"hello")
            with anyio.CancelScope():
                await writers[first].aclose()
            # The other writer remains valid when closed from a different task.
            async with anyio.create_task_group() as group:
                group.start_soon(writers[1 - first].aclose)
            assert len(opened) == 2 and closed == [opened[first], opened[1 - first]]
            assert all(w.closed for w in writers)
            assert all(call.method == "POST" for call in server.calls)

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_abort_interrupts_a_blocked_write_and_releases_thread(backend: str) -> None:
    async def run() -> None:
        started = anyio.Event()
        errors: list[BaseException] = []
        registered: list[object] = []

        class BlockedServer(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                started.set()
                await anyio.sleep_forever()
                raise AssertionError("unreachable")

        async with httpx.AsyncClient(transport=BlockedServer()) as client:
            handle = open_async_file(
                api(AsyncTransport(client)),
                "/blocked",
                "wb",
                on_open=registered.append,
                on_close=registered.remove,
            )
            assert isinstance(handle, AsyncDriveWriter)
            await handle.__aenter__()
            owner = handle._core

            async def write() -> None:
                try:
                    await handle.write(b"x" * (CHUNK_SIZE * 4))
                except BaseException as error:
                    errors.append(error)

            with anyio.fail_after(3):
                async with anyio.create_task_group() as group:
                    group.start_soon(write)
                    await started.wait()
                    await anyio.sleep(0.05)
                    assert not errors
                    await owner.abort()
            assert len(errors) == 1 and isinstance(errors[0], anyio.BrokenResourceError)
            assert handle.closed and not registered
            assert owner._thread is not None and not owner._thread.is_alive()

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_cancel_write_releases_owner(backend: str) -> None:
    async def run() -> None:
        entered = anyio.Event()

        class BlockedServer(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                entered.set()
                await anyio.sleep_forever()
                raise AssertionError("unreachable")

        async with httpx.AsyncClient(transport=BlockedServer()) as client:
            handle = open_async_file(api(AsyncTransport(client)), "/cancel", "wb")
            assert isinstance(handle, AsyncDriveWriter)
            await handle.__aenter__()
            await entered.wait()
            with anyio.move_on_after(0.05) as scope:
                await handle.write(b"x" * (CHUNK_SIZE * 4))
            assert scope.cancel_called
            assert handle.closed
            assert handle._core._thread is not None and not handle._core._thread.is_alive()

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_enter_failure_and_early_success_are_errors(backend: str) -> None:
    class BadApi:
        async def open_write_stream(self, **kwargs: object) -> object:
            raise RuntimeError("open failed")

    class EarlyServer(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"ok": True})

    async def run() -> None:
        active: list[object] = []
        handle = open_async_file(
            BadApi(),  # type: ignore[arg-type]
            "/bad",
            "wb",
            on_open=active.append,
            on_close=active.remove,
        )
        assert isinstance(handle, AsyncDriveWriter)
        with pytest.raises(RuntimeError, match="open failed"):
            await handle.__aenter__()
        assert not active and handle.closed
        assert handle._core._thread is not None and not handle._core._thread.is_alive()
        async with httpx.AsyncClient(transport=EarlyServer()) as client:
            handle = open_async_file(api(AsyncTransport(client)), "/early", "wb")
            assert isinstance(handle, AsyncDriveWriter)
            with pytest.raises(anyio.BrokenResourceError):
                async with handle:
                    # Let the early response complete before attempting the body.
                    await anyio.sleep(0.05)
                    await handle.write(b"not accepted")

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_early_http_error_and_size_and_encoder(backend: str) -> None:
    async def run() -> None:
        async with httpx.AsyncClient(transport=AsyncServer(early=True)) as client:
            handle = open_async_file(api(AsyncTransport(client)), "/early", "wb")
            assert isinstance(handle, AsyncDriveWriter)
            with pytest.raises(DriveFsError) as error:
                async with handle:
                    await anyio.sleep(0.05)
                    await handle.write(b"body")
            assert error.value.status_code == 403
        server = AsyncServer()
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            handle = open_async_file(fs, "/text", "w", encoding="utf-16")
            assert isinstance(handle, AsyncDriveWriter)
            async with handle:
                await handle.write("a")
                await handle.write("b")
            assert b"".join(server.chunks) == "ab".encode("utf-16")
            handle = open_async_file(fs, "/short", "wb", size=2)
            assert isinstance(handle, AsyncDriveWriter)
            with pytest.raises(ValueError, match="shorter"):
                async with handle:
                    await handle.write(b"a")
            handle = open_async_file(fs, "/long", "wb", size=2)
            assert isinstance(handle, AsyncDriveWriter)
            with pytest.raises(ValueError, match="size"):
                async with handle:
                    await handle.write(b"abc")
            handle = open_async_file(fs, "/exact", "wb", size=2)
            assert isinstance(handle, AsyncDriveWriter)
            async with handle:
                await handle.write(b"ab")
            assert handle.closed

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_context_exit_failure_not_lost(backend: str) -> None:
    class Request:
        async def finish(self) -> object:
            class Response:
                response = httpx.Response(200, json={})

                async def aclose(self) -> None:
                    pass

            return Response()

    class Api:
        _client = SimpleNamespace(response_error=DriveResponseError)

        async def open_write_stream(self, **kwargs: object) -> object:
            @asynccontextmanager
            async def stream():  # type: ignore[no-untyped-def]
                yield Request()
                raise RuntimeError("context exit failed")

            return stream()

    async def run() -> None:
        handle = open_async_file(Api(), "/error", "wb")  # type: ignore[arg-type]
        with pytest.raises(RuntimeError, match="context exit failed"):
            async with handle:
                pass
        assert handle.closed

    anyio.run(run, backend=backend)


def test_no_live_owner_threads_after_repeated_runs() -> None:
    def owners() -> set[threading.Thread]:
        return {t for t in threading.enumerate() if t.name == "drive-async-write-owner"}

    before = owners()

    async def run() -> None:
        async with httpx.AsyncClient(transport=AsyncServer()) as client:
            fs = api(AsyncTransport(client))
            for _ in range(10):
                handle = open_async_file(fs, "/test", "wb")
                assert isinstance(handle, AsyncDriveWriter)
                async with handle:
                    await handle.write(b"data")

    anyio.run(run)
    assert owners() == before


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_aborting_close_during_context_cleanup_is_not_success(backend: str) -> None:
    async def run() -> None:
        exiting = anyio.Event()
        errors: list[BaseException] = []

        class Request:
            async def finish(self) -> object:
                class Response:
                    response = httpx.Response(200, json={})

                    async def aclose(self) -> None:
                        pass

                return Response()

        class Api:
            _client = SimpleNamespace(response_error=DriveResponseError)

            async def open_write_stream(self, **kwargs: object) -> object:
                @asynccontextmanager
                async def stream():  # type: ignore[no-untyped-def]
                    yield Request()
                    exiting.set()
                    await anyio.sleep_forever()

                return stream()

        handle = open_async_file(Api(), "/exit", "wb")  # type: ignore[arg-type]
        assert isinstance(handle, AsyncDriveWriter)
        await handle.__aenter__()

        async def close() -> None:
            try:
                await handle.aclose()
            except BaseException as error:
                errors.append(error)

        with anyio.fail_after(3):
            async with anyio.create_task_group() as group:
                group.start_soon(close)
                await exiting.wait()
                await handle.abort()
        assert len(errors) == 1 and isinstance(errors[0], anyio.BrokenResourceError)

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_real_http_bytes_arrive_before_close_and_early_403(backend: str) -> None:
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from vercel.drives._internal.api_client import DriveApiClient
    from vercel.drives._internal.fs_api import DriveFilesystemAPI
    from vercel.drives._internal.options import DriveCredentials

    started = threading.Event()
    received: list[bytes] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:
            if "path=%2Freject" in self.path:
                self.send_response(403)
                self.send_header("Content-Length", "0")
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                return
            while True:
                header = self.rfile.readline()
                if not header:
                    return
                length = int(header.split(b";", 1)[0], 16)
                if not length:
                    self.rfile.readline()
                    break
                received.append(self.rfile.read(length))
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
        async def credentials() -> DriveCredentials:
            return DriveCredentials("token", "team", "project")

        async with httpx.AsyncClient() as client:
            fs = DriveFilesystemAPI(
                DriveApiClient(
                    base_url=f"http://127.0.0.1:{server.server_port}",
                    credentials_factory=credentials,
                    transport=AsyncTransport(client),
                ),
                lambda: None,
                "drive",
            )
            handle = open_async_file(fs, "/stream", "wb")
            assert isinstance(handle, AsyncDriveWriter)
            async with handle:
                await handle.write(b"a" * CHUNK_SIZE)
                assert await anyio.to_thread.run_sync(started.wait, 3)
                assert received and not handle.closed
                await handle.write(b"end")
            assert b"".join(received) == b"a" * CHUNK_SIZE + b"end"
            handle = open_async_file(fs, "/reject", "wb")
            assert isinstance(handle, AsyncDriveWriter)
            with pytest.raises((DriveFsError, httpx.TransportError)):
                async with handle:
                    # An HTTP/1 peer may close while the body is still being sent;
                    # the underlying transport can surface that as a socket error.
                    for _ in range(16):
                        await handle.write(b"b" * CHUNK_SIZE)
            assert handle.closed

    try:
        anyio.run(run, backend=backend)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.xfail(
    strict=True,
    reason="httpx transport can hide a premature HTTP/1 success until after request EOF",
)
@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_real_http_premature_success_must_not_be_accepted(backend: str) -> None:
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from vercel.drives._internal.api_client import DriveApiClient
    from vercel.drives._internal.fs_api import DriveFilesystemAPI
    from vercel.drives._internal.options import DriveCredentials

    responded = threading.Event()
    release = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:
            # Respond to the headers without reading any of the upload body.
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")
            self.wfile.flush()
            responded.set()
            release.wait(5)
            self.close_connection = True

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    async def run() -> None:
        async def credentials() -> DriveCredentials:
            return DriveCredentials("token", "team", "project")

        async with httpx.AsyncClient() as client:
            fs = DriveFilesystemAPI(
                DriveApiClient(
                    base_url=f"http://127.0.0.1:{server.server_port}",
                    credentials_factory=credentials,
                    transport=AsyncTransport(client),
                ),
                lambda: None,
                "drive",
            )
            handle = open_async_file(fs, "/early", "wb")
            assert isinstance(handle, AsyncDriveWriter)
            await handle.__aenter__()
            assert await anyio.to_thread.run_sync(responded.wait, 3)
            with pytest.raises(anyio.BrokenResourceError):
                await handle.write(b"body not consumed by the server")
                await handle.aclose()

    try:
        anyio.run(run, backend=backend)
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join()


def _run_abandoned_writer_process(backend: str, directory: Path, *, leak: bool = False) -> None:
    import subprocess
    import sys
    import textwrap
    import time

    program = textwrap.dedent(
        """
        import sys
        import threading
        from contextlib import asynccontextmanager
        from pathlib import Path
        import anyio
        from vercel.drives._internal.async_drive_file import open_async_file

        directory = Path(sys.argv[2])
        active = []
        cleaned = []

        class Api:
            async def open_write_stream(self, **kwargs):
                @asynccontextmanager
                async def stream():
                    try:
                        yield object()
                    finally:
                        cleaned.append(True)
                return stream()

        writer = open_async_file(
            Api(), '/abandoned', 'wb', on_open=active.append, on_close=active.remove
        )
        async def run():
            await writer.__aenter__()
            assert not writer.closed and active and writer._core._thread.is_alive()
            (directory / 'ready').touch()
            while not (directory / 'release').exists():
                await anyio.sleep(0.05)

        anyio.run(run, backend=sys.argv[1])
        (directory / 'loop-exited').touch()
        writer._core._thread.join(timeout=10)
        assert writer.closed and not active and cleaned == [True]
        assert not writer._core._thread.is_alive()
        if sys.argv[3] == 'leak':
            threading.Thread(target=threading.Event().wait, daemon=False).start()
        (directory / 'main-complete').touch()
        """
    )
    process = subprocess.Popen(
        [sys.executable, "-c", program, backend, str(directory), "leak" if leak else "normal"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    def wait_for_marker(name: str) -> None:
        deadline = time.monotonic() + 30
        while not (directory / name).exists():
            if process.poll() is not None or time.monotonic() >= deadline:
                raise AssertionError(f"child did not reach {name}")
            time.sleep(0.05)

    try:
        # Startup and imports have their own budget; shutdown is timed only
        # after the live writer and its loop have acknowledged the parent.
        wait_for_marker("ready")
        (directory / "release").touch()
        wait_for_marker("main-complete")
        try:
            stdout, stderr = process.communicate(timeout=0.5 if leak else 10)
        except subprocess.TimeoutExpired as error:
            raise AssertionError("child did not exit after cleanup") from error
        assert process.returncode == 0, f"child failed: {stdout}\n{stderr}"
        assert (directory / "loop-exited").exists()
    except BaseException as error:
        if process.poll() is None:
            process.kill()
        stdout, stderr = process.communicate()
        stages = [
            name
            for name in ("ready", "loop-exited", "main-complete")
            if (directory / name).exists()
        ]
        raise AssertionError(
            f"{error}; child stages: {stages}; stdout: {stdout}; stderr: {stderr}"
        ) from error


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_abandoned_writer_does_not_block_loop_or_process_shutdown(
    backend: str, tmp_path: Path
) -> None:
    _run_abandoned_writer_process(backend, tmp_path)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_abandoned_writer_process_check_detects_a_shutdown_leak(
    backend: str, tmp_path: Path
) -> None:
    with pytest.raises(AssertionError, match="child did not exit after cleanup"):
        _run_abandoned_writer_process(backend, tmp_path, leak=True)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_cancellation_while_opening_unregisters_and_joins(backend: str) -> None:
    class Api:
        async def open_write_stream(self, **kwargs: object) -> object:
            await anyio.sleep_forever()
            raise AssertionError("unreachable")

    async def run() -> None:
        active: list[object] = []
        handle = open_async_file(
            Api(),  # type: ignore[arg-type]
            "/cancel",
            "wb",
            on_open=active.append,
            on_close=active.remove,
        )
        assert isinstance(handle, AsyncDriveWriter)
        with anyio.move_on_after(0.05) as scope:
            await handle.__aenter__()
        assert scope.cancel_called and handle.closed and not active
        assert handle._core._thread is not None and not handle._core._thread.is_alive()

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
@pytest.mark.parametrize("operation", ["write", "close"])
def test_cancel_while_waiting_for_command_lock_aborts_writer(backend: str, operation: str) -> None:
    async def run() -> None:
        started = anyio.Event()
        active: list[object] = []
        writer_errors: list[BaseException] = []
        cancelled: list[bool] = []

        class BlockedServer(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                started.set()
                await anyio.sleep_forever()
                raise AssertionError("unreachable")

        async with httpx.AsyncClient(transport=BlockedServer()) as client:
            handle = open_async_file(
                api(AsyncTransport(client)),
                "/blocked",
                "wb",
                on_open=active.append,
                on_close=active.remove,
            )
            assert isinstance(handle, AsyncDriveWriter)
            await handle.__aenter__()

            async def write_until_blocked() -> None:
                try:
                    await handle.write(b"x" * (CHUNK_SIZE * 4))
                except BaseException as error:
                    writer_errors.append(error)

            async def cancel_waiter() -> None:
                with anyio.CancelScope() as scope:
                    scope.cancel()
                    try:
                        if operation == "close":
                            await handle.aclose()
                        else:
                            await handle._core.write(b"second")
                    except anyio.get_cancelled_exc_class():
                        cancelled.append(True)
                        raise

            with anyio.fail_after(3):
                async with anyio.create_task_group() as group:
                    group.start_soon(write_until_blocked)
                    await started.wait()
                    while not handle._core._lock.locked():
                        await anyio.sleep(0)
                    await cancel_waiter()
            assert cancelled == [True]
            assert len(writer_errors) == 1
            assert isinstance(writer_errors[0], anyio.BrokenResourceError)
            assert handle.closed and not active
            assert handle._core._thread is not None and not handle._core._thread.is_alive()

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_close_from_worker_holding_only_default_limiter_token(backend: str) -> None:
    async def run() -> None:
        limiter = anyio.to_thread.current_default_thread_limiter()
        old_limit = limiter.total_tokens
        limiter.total_tokens = 1
        try:
            async with httpx.AsyncClient(transport=AsyncServer()) as client:
                handle = open_async_file(api(AsyncTransport(client)), "/file", "wb")
                assert isinstance(handle, AsyncDriveWriter)
                await handle.__aenter__()
                await handle.write(b"bytes")

                def close_from_worker() -> None:
                    anyio.from_thread.run(handle.aclose)

                with anyio.fail_after(3):
                    await anyio.to_thread.run_sync(close_from_worker, abandon_on_cancel=True)
                assert handle.closed
                assert handle._core._thread is not None and not handle._core._thread.is_alive()
        finally:
            limiter.total_tokens = old_limit

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_entry_context_propagates_to_credentials_and_transport(backend: str) -> None:
    import contextvars

    from vercel.drives._internal.api_client import DriveApiClient
    from vercel.drives._internal.fs_api import DriveFilesystemAPI
    from vercel.drives._internal.options import DriveCredentials

    trace: contextvars.ContextVar[str] = contextvars.ContextVar("drive-test-trace", default="unset")
    credential: contextvars.ContextVar[str] = contextvars.ContextVar(
        "drive-test-credential", default="missing"
    )

    async def run() -> None:
        observed: list[tuple[str, str]] = []

        async def credentials() -> DriveCredentials:
            observed.append(("credentials", trace.get()))
            await anyio.lowlevel.checkpoint()
            return DriveCredentials(credential.get(), "team", "project")

        class ContextServer(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                assert request.headers["authorization"] == "Bearer entry-token"
                observed.append(("transport", trace.get()))
                await request.aread()
                observed.append(("body", trace.get()))
                return httpx.Response(200, json={})

        async with httpx.AsyncClient(transport=ContextServer()) as client:
            fs = DriveFilesystemAPI(
                DriveApiClient(
                    base_url="https://test",
                    credentials_factory=credentials,
                    transport=AsyncTransport(client),
                ),
                lambda: None,
                "drive",
            )
            trace.set("construction")
            handle = open_async_file(
                fs,
                "/file",
                "wb",
                on_open=lambda _: None,
                on_close=lambda _: observed.append(("close", trace.get())),
            )
            assert isinstance(handle, AsyncDriveWriter)
            trace.set("entry-trace")
            credential.set("entry-token")
            await handle.__aenter__()
            trace.set("caller-changed")
            credential.set("other-token")
            await handle.write(b"data")
            await handle.aclose()
        assert observed == [
            ("credentials", "entry-trace"),
            ("transport", "entry-trace"),
            ("body", "entry-trace"),
            ("close", "entry-trace"),
        ]
        assert trace.get() == "caller-changed"

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
@pytest.mark.parametrize(
    ("payload", "valid"),
    [
        (b"{}", True),
        (b'{"ok":true}', True),
        (b"", False),
        (b"not json", False),
        (b"[]", False),
        (b"null", False),
        (b"7", False),
    ],
)
def test_success_response_shape_and_custom_error(backend: str, payload: bytes, valid: bool) -> None:
    class CustomResponseError(DriveResponseError):
        pass

    class ResponseServer(httpx.AsyncBaseTransport):
        response: httpx.Response | None = None

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            await request.aread()
            self.response = httpx.Response(200, content=payload)
            return self.response

    async def run() -> None:
        server = ResponseServer()
        active: list[object] = []
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            fs._client.response_error = CustomResponseError
            handle = open_async_file(
                fs, "/file", "wb", on_open=active.append, on_close=active.remove
            )
            assert isinstance(handle, AsyncDriveWriter)
            if valid:
                async with handle:
                    await handle.write(b"body")
            else:
                with pytest.raises(CustomResponseError, match="Drive filesystem response"):
                    async with handle:
                        await handle.write(b"body")
            assert handle.closed and not active
            assert server.response is not None and server.response.is_closed
            assert handle._core._thread is not None and not handle._core._thread.is_alive()

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_cancelled_aclose_at_entry_aborts_and_preserves_cancellation(backend: str) -> None:
    async def run() -> None:
        active: list[object] = []
        saw_cancel = False
        async with httpx.AsyncClient(transport=AsyncServer()) as client:
            handle = open_async_file(
                api(AsyncTransport(client)),
                "/file",
                "wb",
                on_open=active.append,
                on_close=active.remove,
            )
            assert isinstance(handle, AsyncDriveWriter)
            await handle.__aenter__()
            with anyio.CancelScope() as scope:
                scope.cancel()
                try:
                    await handle.aclose()
                except anyio.get_cancelled_exc_class():
                    saw_cancel = True
                    raise
            assert saw_cancel and handle.closed and not active
            assert handle._core._thread is not None and not handle._core._thread.is_alive()

    anyio.run(run, backend=backend)
