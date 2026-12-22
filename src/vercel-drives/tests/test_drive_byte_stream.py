"""Public byte-stream upload invariants, backpressure, and cleanup."""

from collections.abc import AsyncIterator

import anyio
import httpx2 as httpx
import pytest
from conftest import DRIVES_URL, DriveApi, drive_json
from hypothesis import given, settings, strategies as st
from test_drive_file_handles import api as filesystem_api

import vendor.respx as respx
from vercel._internal.core.http import AsyncTransport, SyncTransport
from vercel.drives._internal.async_filesystem import DriveFilesystem
from vercel.drives._internal.errors import DriveResponseError
from vercel.drives._internal.filesystem import FilesystemCore
from vercel.drives._internal.sync_filesystem import SyncDriveFilesystem

FS_URL = f"{DRIVES_URL}/cache/fs"


# @lat: [[vercel-drives#Tests]]
@settings(max_examples=30, deadline=None)
@given(sync=st.booleans(), chunks=st.lists(st.binary(max_size=30), max_size=20))
async def test_stream_preserves_all_chunk_sequences(sync: bool, chunks: list[bytes]) -> None:
    api = DriveApi(sync=sync)

    async def async_source() -> AsyncIterator[bytes]:
        for chunk in chunks:
            yield chunk

    with respx.mock(assert_all_called=False) as router:
        router.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
        write = router.post(f"{FS_URL}/write").respond(200, json={})
        async with api.session():
            fs = (await api.call("get_drive", name_or_id="cache")).fs()
            source = iter(chunks) if sync else async_source()
            await api.call(fs.write_byte_stream, path="file", source=source)
        assert write.calls.last.request.content == b"".join(chunks)


class SyncReader:
    def __init__(self) -> None:
        self.count = 0
        self.permitted = False
        self.closed = False

    def read(self, size: int = -1) -> bytes:
        assert self.permitted and size == 65536
        self.permitted = False
        self.count += 1
        return b"chunk" if self.count < 4 else b""

    def close(self) -> None:
        self.closed = True


def test_sync_upload_pulls_only_as_transport_consumes() -> None:
    source = SyncReader()

    class Server(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            assert source.count == 0
            assert isinstance(request.stream, httpx.SyncByteStream)
            iterator = iter(request.stream)
            for _ in range(3):
                source.permitted = True
                assert next(iterator) == b"chunk"
            source.permitted = True
            assert next(iterator, None) is None
            return httpx.Response(200, json={})

    with httpx.Client(transport=Server()) as client:
        fs = SyncDriveFilesystem(
            FilesystemCore(filesystem_api(SyncTransport(client)), DriveResponseError)
        )
        fs.write_byte_stream("file", source)
    assert source.count == 4 and not source.closed


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_async_upload_pulls_only_as_transport_consumes(backend: str) -> None:
    async def run() -> None:
        class Reader(SyncReader):
            async def read(self, size: int = -1) -> bytes:  # type: ignore[override]
                await anyio.lowlevel.checkpoint()
                return super().read(size)

        source = Reader()

        class Server(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                assert source.count == 0
                assert isinstance(request.stream, httpx.AsyncByteStream)
                iterator = request.stream.__aiter__()
                for _ in range(3):
                    source.permitted = True
                    assert await anext(iterator) == b"chunk"
                source.permitted = True
                assert await anext(iterator, None) is None
                return httpx.Response(200, json={})

        async with httpx.AsyncClient(transport=Server()) as client:
            fs = DriveFilesystem(
                FilesystemCore(filesystem_api(AsyncTransport(client)), DriveResponseError)
            )
            await fs.write_byte_stream("file", source)
        assert source.count == 4 and not source.closed

    anyio.run(run, backend=backend)


@respx.mock
async def test_failed_upload_does_not_flush_and_does_not_close_source(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    respx.post(f"{FS_URL}/write").respond(200, json={})
    flush = respx.post(f"{FS_URL}/flush").respond(200, json={"revision": "unexpected"})

    class SyncFailure:
        closed = False

        def read(self, size: int = -1) -> bytes:
            raise ValueError("source failed")

        def close(self) -> None:
            self.closed = True

    class AsyncFailure:
        closed = False

        async def read(self, size: int = -1) -> bytes:
            raise ValueError("source failed")

        async def aclose(self) -> None:
            self.closed = True

    source = SyncFailure() if api.sync else AsyncFailure()
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        if api.sync:
            with fs, pytest.raises(ValueError, match="source failed"):
                await api.call(fs.write_byte_stream, path="file", source=source)
        else:
            async with fs:
                with pytest.raises(ValueError, match="source failed"):
                    await api.call(fs.write_byte_stream, path="file", source=source)
    assert not source.closed and not flush.called


@respx.mock
async def test_confirmed_stream_is_flushed_but_rejection_is_not(api: DriveApi) -> None:
    from contextlib import AsyncExitStack

    from vercel.drives import DriveFsError

    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    write = respx.post(f"{FS_URL}/write").mock(
        side_effect=[
            httpx.Response(200, json={}),
            httpx.Response(403, json={"error": {"code": "forbidden"}}),
        ]
    )
    flush = respx.post(f"{FS_URL}/flush").respond(200, json={"revision": "confirmed"})

    async def async_source() -> AsyncIterator[bytes]:
        yield b"data"

    def source():  # type: ignore[no-untyped-def]
        return iter([b"data"]) if api.sync else async_source()

    async with api.session():
        drive = await api.call("get_drive", name_or_id="cache")
        fs = drive.fs()
        async with AsyncExitStack() as stack:
            if api.sync:
                stack.enter_context(fs)
            else:
                await stack.enter_async_context(fs)
            await api.call(fs.write_byte_stream, path="good", source=source())
            with pytest.raises(DriveFsError):
                await api.call(fs.write_byte_stream, path="bad", source=source())
        assert fs.last_flush.revision == "confirmed"
    assert write.call_count == 2 and flush.call_count == 1


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_cancelled_stream_keeps_source_open_and_cleans_request(backend: str) -> None:
    async def run() -> None:
        started = anyio.Event()
        cleaned = anyio.Event()
        paths: list[str] = []

        class Server(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                paths.append(request.url.path)
                try:
                    assert isinstance(request.stream, httpx.AsyncByteStream)
                    assert await anext(request.stream.__aiter__()) == b"data"
                    started.set()
                    await anyio.sleep_forever()
                finally:
                    cleaned.set()
                raise AssertionError("unreachable")

        class Source:
            closed = False

            async def read(self, size: int = -1) -> bytes:
                return b"data"

            async def aclose(self) -> None:
                self.closed = True

        source = Source()
        async with httpx.AsyncClient(transport=Server()) as client:
            fs = DriveFilesystem(
                FilesystemCore(filesystem_api(AsyncTransport(client)), DriveResponseError)
            )
            async with fs:
                async with anyio.create_task_group() as group:
                    group.start_soon(fs.write_byte_stream, "file", source)
                    await started.wait()
                    group.cancel_scope.cancel()
            assert cleaned.is_set() and not source.closed
            assert paths == ["/v1/drives/drive/fs/write"]

    anyio.run(run, backend=backend)
