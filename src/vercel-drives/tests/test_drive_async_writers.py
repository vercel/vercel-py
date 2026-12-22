"""Async writer lifecycle on both AnyIO backends, without background owners."""

import threading

import anyio
import httpx2 as httpx
import pytest
from test_drive_file_handles import AsyncServer, api

from vercel._internal.core.http import AsyncTransport
from vercel.drives._internal.async_filesystem import DriveFilesystem
from vercel.drives._internal.errors import DriveResponseError
from vercel.drives._internal.filesystem import FilesystemCore


def filesystem(client: httpx.AsyncClient) -> DriveFilesystem:
    return DriveFilesystem(FilesystemCore(api(AsyncTransport(client)), DriveResponseError))


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
@pytest.mark.parametrize("first", [0, 1])
def test_writers_close_in_either_order(backend: str, first: int) -> None:
    async def run() -> None:
        server = AsyncServer()
        async with httpx.AsyncClient(transport=server) as client:
            fs = filesystem(client)
            writers = [fs.open(str(i), "wb") for i in range(2)]
            for writer in writers:
                await writer.__aenter__()
                await writer.write(b"hello")
            assert not server.calls
            with anyio.CancelScope():
                await writers[first].aclose()
            async with anyio.create_task_group() as group:
                group.start_soon(writers[1 - first].aclose)
            assert len(server.calls) == 2 and all(w.closed for w in writers)

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
@pytest.mark.parametrize("action", ["cancel", "abort"])
def test_interrupted_close_releases_staging_and_is_not_flushed(backend: str, action: str) -> None:
    async def run() -> None:
        started = anyio.Event()
        finished = anyio.Event()
        errors: list[BaseException] = []
        calls: list[str] = []

        class BlockedServer(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                calls.append(request.url.path)
                try:
                    started.set()
                    await anyio.sleep_forever()
                finally:
                    finished.set()
                raise AssertionError("unreachable")

        async with httpx.AsyncClient(transport=BlockedServer()) as client:
            fs = filesystem(client)
            async with fs:
                writer = fs.open("blocked", "wb")
                await writer.__aenter__()
                await writer.write(b"staged")

                async def close() -> None:
                    try:
                        await writer.aclose()
                    except BaseException as error:
                        errors.append(error)

                with anyio.fail_after(3):
                    async with anyio.create_task_group() as group:
                        group.start_soon(close)
                        await started.wait()
                        if action == "abort":
                            await writer.abort()
                        else:
                            group.cancel_scope.cancel()
                assert writer.closed and finished.is_set()
            assert len(errors) == 1
            if action == "abort":
                assert isinstance(errors[0], anyio.BrokenResourceError)
            else:
                assert isinstance(errors[0], anyio.get_cancelled_exc_class())
            assert calls == ["/v1/drives/drive/fs/write"]

    anyio.run(run, backend=backend)


def test_no_per_writer_threads() -> None:
    before = {thread.ident for thread in threading.enumerate()}

    async def run() -> None:
        async with httpx.AsyncClient(transport=AsyncServer()) as client:
            writer = filesystem(client).open("file", "wb")
            await writer.__aenter__()
            await writer.write(b"data")
            assert not any(t.name == "drive-async-write-owner" for t in threading.enumerate())
            await writer.aclose()

    anyio.run(run)
    assert not any(
        t.ident not in before and t.name == "drive-async-write-owner" for t in threading.enumerate()
    )
