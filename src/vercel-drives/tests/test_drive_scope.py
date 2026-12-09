"""Managed and manual Drive filesystem scope behavior."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx2 as httpx
import pytest
from conftest import DRIVES_URL, DriveApi, drive_json

import vendor.respx as respx
from vercel.drives import DriveFsError

FS_URL = f"{DRIVES_URL}/cache/fs"


@asynccontextmanager
async def managed(api: DriveApi, fs: Any) -> AsyncIterator[Any]:
    if api.sync:
        with fs:
            yield fs
    else:
        async with fs:
            yield fs


@asynccontextmanager
async def batch_scope(api: DriveApi, fs: Any) -> AsyncIterator[Any]:
    if api.sync:
        with fs.batch(cwd="dir") as batch:
            yield batch
    else:
        async with fs.batch(cwd="dir") as batch:
            yield batch


@respx.mock
async def test_managed_flush_and_manual_usage(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    write = respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        drive = await api.call("get_drive", name_or_id="cache")
        first, second = drive.fs(), drive.fs()
        assert first is not second
        async with managed(api, first):
            pass
        assert first.last_flush is None
        assert flush.call_count == 0
        async with managed(api, second):
            await api.call(second.write_text, path="file.txt", text="hello", cwd="dir")
        assert second.last_flush.revision == "r1"
        assert flush.call_count == 1
        assert dict(write.calls.last.request.url.params)["path"] == "/dir/file.txt"
        with pytest.raises(RuntimeError, match="closed"):
            await api.call(second.write_bytes, path="/file", data=b"x")
        with pytest.raises(RuntimeError, match="only be entered once"):
            async with managed(api, second):
                pass

        manual = drive.fs()
        await api.call(manual.write_bytes, path="another", data=b"x")
        assert flush.call_count == 1
        result = await api.call(manual.flush)
        assert result.revision == "r1" and manual.last_flush == result
        assert flush.call_count == 2


@respx.mock
async def test_body_exception_flushes_and_preserves_original(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        body_error = ValueError("body failed")
        with pytest.raises(ValueError) as error:
            async with managed(api, fs):
                await api.call(fs.write_bytes, path="/a", data=b"a")
                raise body_error
        assert error.value is body_error
        assert flush.call_count == 1
        assert fs.last_flush.revision == "r1"


@respx.mock
async def test_flush_failure_chains_behind_body_error(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(400, json={"error": {"code": "failure"}})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        body_error = ValueError("body failed")
        with pytest.raises(ValueError) as error:
            async with managed(api, fs):
                await api.call(fs.write_bytes, path="/a", data=b"a")
                raise body_error
        assert error.value is body_error
        assert isinstance(error.value.__cause__, DriveFsError)
        assert error.value.__cause__.code == "failure"
        assert fs.last_flush is None


@respx.mock
async def test_batch_body_error_discards_staging_but_flushes_prior_work(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    batch_route = respx.post(f"{FS_URL}/batch").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(ValueError, match="stage failure"):
            async with managed(api, fs):
                await api.call(fs.write_bytes, path="/a", data=b"a")
                async with batch_scope(api, fs) as batch:
                    batch.write_text("later", "not sent")
                    raise ValueError("stage failure")
        assert not batch_route.called
        assert flush.call_count == 1


@respx.mock
async def test_failed_batch_still_flushes_partial_changes_on_outer_exit(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    batch_route = respx.post(f"{FS_URL}/batch").mock(
        return_value=httpx.Response(
            400, json={"error": {"code": "ENOSPC", "opIndex": 1, "appliedOps": 1}}
        )
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(DriveFsError) as error:
            async with managed(api, fs):
                async with batch_scope(api, fs) as batch:
                    batch.write_bytes("first", b"a")
                    batch.remove("second")
        assert error.value.applied_ops == 1
        assert batch_route.call_count == 1
        assert flush.call_count == 1


@respx.mock
async def test_unclosed_writer_is_aborted_before_scope_flush(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(RuntimeError, match="open writable file"):
            async with managed(api, fs):
                file = fs.open("/file", "wb")
                if api.sync:
                    file.__enter__()
                    file.write(b"unfinished")
                else:
                    await file.__aenter__()
                    await file.write(b"unfinished")
        assert file.closed
        assert flush.call_count == 1


def test_cancel_during_scope_exit_attempts_bounded_shielded_flush() -> None:
    import anyio

    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.filesystem import DriveFsFlushResult

    async def exercise() -> None:
        class FakeCore:
            calls = 0

            async def flush(self) -> DriveFsFlushResult:
                self.calls += 1
                if self.calls == 1:
                    scope.cancel()
                    await anyio.lowlevel.checkpoint()
                return DriveFsFlushResult(revision="rev")

        core = FakeCore()
        fs = DriveFilesystem(core)  # type: ignore[arg-type]
        with anyio.CancelScope() as scope:
            async with fs:
                fs._state.attempted()
                fs._state.completed()
        assert core.calls == 2
        assert fs.last_flush is not None and fs.last_flush.revision == "rev"
        assert scope.cancel_called

    for backend in ("asyncio", "trio"):
        anyio.run(exercise, backend=backend)


@respx.mock
async def test_scoped_open_streams_and_closes_before_flush(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    write = respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            if api.sync:
                with fs.open("out.bin", "wb", cwd="nested") as file:
                    assert file.write(b"hello ") == 6
                    assert file.write(b"world") == 5
            else:
                async with fs.open("out.bin", "wb", cwd="nested") as file:
                    assert await file.write(b"hello ") == 6
                    assert await file.write(b"world") == 5
        assert file.closed and fs.last_flush.revision == "r1"
    assert write.call_count == 1 and write.calls.last.request.content == b"hello world"
    assert dict(write.calls.last.request.url.params)["path"] == "/nested/out.bin"
    assert flush.call_count == 1


@respx.mock
async def test_flush_before_open_writer_completes_flushes_again_on_exit(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            if api.sync:
                with fs.open("/a", "wb") as file:
                    file.write(b"abc")
                    fs.flush()
            else:
                async with fs.open("/a", "wb") as file:
                    await file.write(b"abc")
                    await fs.flush()
        assert flush.call_count == 2


def test_scope_reports_other_inflight_mutations() -> None:
    import anyio

    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.filesystem import DriveFsFlushResult

    async def exercise() -> None:
        started = anyio.Event()
        release = anyio.Event()

        class FakeCore:
            async def write_bytes(self, *args: object, **kwargs: object) -> None:
                started.set()
                await release.wait()

            async def flush(self) -> DriveFsFlushResult:
                return DriveFsFlushResult(revision="r1")

        fs = DriveFilesystem(FakeCore())  # type: ignore[arg-type]
        async with anyio.create_task_group() as tasks:
            try:
                with pytest.raises(RuntimeError, match="operations still in progress"):
                    async with fs:
                        tasks.start_soon(fs.write_bytes, "/file", b"data")
                        await started.wait()
            finally:
                release.set()

    for backend in ("asyncio", "trio"):
        anyio.run(exercise, backend=backend)


@respx.mock
async def test_stream_write_rejects_malformed_success(api: DriveApi) -> None:
    from vercel.drives import DriveResponseError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, text="not json"))
    respx.post(f"{FS_URL}/flush").mock(return_value=httpx.Response(200, json={"revision": "r1"}))
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(DriveResponseError):
            async with managed(api, fs):
                if api.sync:
                    with fs.open("/file", "wb") as file:
                        file.write(b"payload")
                else:
                    async with fs.open("/file", "wb") as file:
                        await file.write(b"payload")


@respx.mock
async def test_two_open_writers_can_close_out_of_order(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    write = respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            first = fs.open("first", "wb")
            second = fs.open("second", "wb")
            if api.sync:
                first.__enter__()
                second.__enter__()
                first.write(b"1")
                second.write(b"2")
                first.close()
                second.close()
            else:
                await first.__aenter__()
                await second.__aenter__()
                await first.write(b"1")
                await second.write(b"2")
                await first.aclose()
                await second.aclose()
        assert first.closed and second.closed
    assert write.call_count == 2 and flush.call_count == 1


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_cancelled_scope_aborts_writer_then_flushes(backend: str) -> None:
    import anyio

    from vercel._internal.core.http import AsyncTransport
    from vercel.drives._internal.api_client import DriveApiClient
    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.errors import DriveResponseError
    from vercel.drives._internal.filesystem import FilesystemCore
    from vercel.drives._internal.fs_api import DriveFilesystemAPI
    from vercel.drives._internal.options import DriveCredentials

    async def exercise() -> None:
        requests = []

        async def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request.url.path)
            if request.url.path.endswith("/flush"):
                return httpx.Response(200, json={"revision": "r1"})
            await request.aread()
            return httpx.Response(200, json={})

        async def credentials() -> DriveCredentials:
            return DriveCredentials("token", "team", "project")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            api = DriveFilesystemAPI(
                DriveApiClient(
                    base_url="https://test",
                    credentials_factory=credentials,
                    transport=AsyncTransport(client),
                ),
                lambda: None,
                "cache",
            )
            fs = DriveFilesystem(FilesystemCore(api, DriveResponseError))
            with anyio.CancelScope() as cancel:
                async with fs:
                    writer = fs.open("/file", "wb")
                    await writer.__aenter__()
                    await writer.write(b"partial")
                    cancel.cancel()
                    await anyio.lowlevel.checkpoint()
            assert cancel.cancel_called and writer.closed
            assert fs.last_flush is not None and fs.last_flush.revision == "r1"
            assert any(path.endswith("/flush") for path in requests)

    anyio.run(exercise, backend=backend)


@respx.mock
async def test_open_read_uses_snapshot_ref(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    read = respx.get(f"{FS_URL}/read").mock(return_value=httpx.Response(200, content=b"abc"))
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            if api.sync:
                with fs.open("data.bin", "rb", ref="snap") as file:
                    assert file.read() == b"abc"
            else:
                async with fs.open("data.bin", "rb", ref="snap") as file:
                    assert await file.read() == b"abc"
    assert dict(read.calls.last.request.url.params)["ref"] == "snap"
