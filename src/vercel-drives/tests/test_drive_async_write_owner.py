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
                project_id="project",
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
