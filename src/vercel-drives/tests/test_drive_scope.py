"""Managed and manual Drive filesystem scope behavior."""

import io
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx2 as httpx
import pytest
from conftest import DRIVES_URL, DriveApi, drive_json

import vendor.respx as respx
from vercel.drives import DriveCredentials, DriveCredentialsError, DriveFsError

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
async def batch_scope(api: DriveApi, fs: Any, **kwargs: Any) -> AsyncIterator[Any]:
    if api.sync:
        with fs.batch(cwd="dir", **kwargs) as batch:
            yield batch
    else:
        async with fs.batch(cwd="dir", **kwargs) as batch:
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
async def test_filesystem_rejects_other_project_before_sending(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    credentials = DriveCredentials("original", "team_123", "prj_123")

    class AsyncArchive:
        async def read(self, size: int = -1) -> bytes:
            pytest.fail("must not read the archive when the project changed")

    async with api.session(options=api.options(credentials_factory=lambda: credentials)):
        drive = await api.call("get_drive", name_or_id="cache")
        credentials = DriveCredentials("other", "team_456", "prj_456")
        fs = drive.fs()
        with pytest.raises(DriveCredentialsError, match="prj_123.*prj_456"):
            await api.call(fs.read_bytes, path="file")
        with pytest.raises(DriveCredentialsError, match="prj_123.*prj_456"):
            async with managed(api, fs.open_read("file")):
                pytest.fail("must not open a read stream")
        with pytest.raises(DriveCredentialsError, match="prj_123.*prj_456"):
            async with managed(api, fs.open("file", "wb")):
                pytest.fail("must not open a write stream")
        with pytest.raises(DriveCredentialsError, match="prj_123.*prj_456"):
            await api.call(fs.export)
        source = io.BytesIO(b"tar")
        with pytest.raises(DriveCredentialsError, match="prj_123.*prj_456"):
            await api.call(fs.import_archive, content=source if api.sync else AsyncArchive())
        assert source.tell() == 0


@pytest.mark.parametrize("auto_flush", [False, True])
@respx.mock
async def test_filesystem_rejects_project_change_between_write_and_flush(
    api: DriveApi, auto_flush: bool
) -> None:
    lookup = respx.get(f"{DRIVES_URL}/cache").mock(
        return_value=httpx.Response(200, json=drive_json())
    )
    write = respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    credentials = DriveCredentials("original", "team_123", "prj_123")
    async with api.session(options=api.options(credentials_factory=lambda: credentials)):
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        credentials = DriveCredentials("refreshed", "team_123", "prj_123")
        other = DriveCredentials("other", "team_123", "prj_456")
        with pytest.raises(DriveCredentialsError, match="prj_123.*prj_456"):
            if auto_flush:
                async with managed(api, fs):
                    await api.call(fs.write_bytes, path="file", data=b"written")
                    credentials = other
            else:
                await api.call(fs.write_bytes, path="file", data=b"written")
                credentials = other
                await api.call(fs.flush)
        assert not flush.called and fs.last_flush is None

        credentials = DriveCredentials("restored", "team_123", "prj_123")
        if auto_flush:
            fs = (await api.call("get_drive", name_or_id="cache")).fs()
        assert (await api.call(fs.flush)).revision == "r1"
    assert lookup.calls[0].request.headers["authorization"] == "Bearer original"
    assert write.call_count == 1
    assert write.calls.last.request.headers["authorization"] == "Bearer refreshed"
    assert write.calls.last.request.url.params["projectId"] == "prj_123"
    assert flush.call_count == 1
    assert flush.calls.last.request.headers["authorization"] == "Bearer restored"
    assert flush.calls.last.request.url.params["projectId"] == "prj_123"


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
async def test_flush_failure_preserves_body_error_and_cause(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(400, json={"error": {"code": "failure"}})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        body_error = ValueError("body failed")
        cause = KeyError("cause")
        with pytest.raises(ValueError) as error:
            async with managed(api, fs):
                await api.call(fs.write_bytes, path="/a", data=b"a")
                raise body_error from cause
        assert error.value is body_error
        assert error.value.__cause__ is cause
        assert "cleanup failed" in error.value.__notes__[0]
        assert flush.call_count == 1
        assert fs.last_flush is None


@respx.mock
async def test_batch_body_error_discards_staging_but_flushes_prior_write(api: DriveApi) -> None:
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
async def test_failed_batch_flushes_confirmed_prefix(api: DriveApi) -> None:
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
async def test_unclosed_writer_is_aborted_without_scope_flush(api: DriveApi) -> None:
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
        assert flush.call_count == 0


def test_cancel_during_scope_flush_does_not_retry() -> None:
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
                fs._state.completed(succeeded=True)
        assert core.calls == 1
        assert fs.last_flush is None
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
            flush_calls = 0

            async def write_bytes(self, *args: object, **kwargs: object) -> None:
                started.set()
                await release.wait()

            async def flush(self) -> DriveFsFlushResult:
                self.flush_calls += 1
                return DriveFsFlushResult(revision="r1")

        core = FakeCore()
        fs = DriveFilesystem(core)  # type: ignore[arg-type]
        async with anyio.create_task_group() as tasks:
            try:
                with pytest.raises(RuntimeError, match="operations still in progress"):
                    async with fs:
                        tasks.start_soon(fs.write_bytes, "/file", b"data")
                        await started.wait()
            finally:
                release.set()
        assert core.flush_calls == 0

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
def test_cancelled_scope_aborts_writer_without_flush(backend: str) -> None:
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
                project_id="project",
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
            assert fs.last_flush is None
            assert not any(path.endswith("/flush") for path in requests)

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


@respx.mock
async def test_caught_conflict_without_a_success_does_not_flush(api: DriveApi) -> None:
    from vercel.drives import DriveRevisionConflictError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    write = respx.post(f"{FS_URL}/write").mock(
        return_value=httpx.Response(
            409, json={"error": {"code": "revision_conflict", "pending": True}}
        )
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "other"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(DriveRevisionConflictError) as error:
                await api.call(fs.write_text, path="/a", text="new", if_revision="old")
            assert error.value.pending is True
        assert fs.last_flush is None
    assert write.call_count == 1 and flush.call_count == 0


@respx.mock
async def test_uncaught_conflict_flushes_prior_success(api: DriveApi) -> None:
    from vercel.drives import DriveRevisionConflictError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    write = respx.post(f"{FS_URL}/write").mock(
        side_effect=[
            httpx.Response(200, json={}),
            httpx.Response(409, json={"error": {"code": "revision_conflict", "pending": True}}),
        ]
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(DriveRevisionConflictError):
            async with managed(api, fs):
                await api.call(fs.write_bytes, path="/first", data=b"written")
                await api.call(fs.write_bytes, path="/next", data=b"no", if_revision="old")
        assert fs.last_flush.revision == "r1"
    assert write.call_count == 2 and flush.call_count == 1


@respx.mock
async def test_caught_conflict_after_success_flushes_confirmed_write(api: DriveApi) -> None:
    from vercel.drives import DriveRevisionConflictError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(
        side_effect=[
            httpx.Response(200, json={}),
            httpx.Response(409, json={"error": {"code": "revision_conflict", "pending": True}}),
        ]
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            await api.call(fs.write_bytes, path="/first", data=b"written")
            with pytest.raises(DriveRevisionConflictError):
                await api.call(fs.write_bytes, path="/next", data=b"no", if_revision="old")
        assert fs.last_flush.revision == "r1"
    assert flush.call_count == 1


@pytest.mark.parametrize("auto_flush", [False, True])
@pytest.mark.parametrize("status", [429, 500, None])
@respx.mock
async def test_flush_failure_propagates_without_retry(
    api: DriveApi, delays: list[float], auto_flush: bool, status: int | None
) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush")
    expected_error: type[Exception]
    if status is None:
        flush.mock(side_effect=httpx.ReadError("connection lost"))
        expected_error = httpx.ReadError
    else:
        flush.mock(return_value=httpx.Response(status, json={"error": {"code": "flush_failed"}}))
        expected_error = DriveFsError
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(expected_error) as error:
            async with managed(api, fs):
                await api.call(fs.write_bytes, path="/a", data=b"written")
                if not auto_flush:
                    await api.call(fs.flush)
        if isinstance(error.value, DriveFsError):
            assert error.value.status_code == status and error.value.code == "flush_failed"
        assert fs.last_flush is None
    assert flush.call_count == 1 and not delays


@respx.mock
async def test_caught_stream_conflict_without_success_does_not_flush(api: DriveApi) -> None:
    from vercel.drives import DriveRevisionConflictError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(
        return_value=httpx.Response(
            409, json={"error": {"code": "revision_conflict", "pending": True}}
        )
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(DriveRevisionConflictError):
                if api.sync:
                    with fs.open("/file", "wb", if_revision="old") as file:
                        file.write(b"content")
                else:
                    async with fs.open("/file", "wb", if_revision="old") as file:
                        await file.write(b"content")
        assert fs.last_flush is None
    assert flush.call_count == 0


@respx.mock
@pytest.mark.parametrize("revision", [None, "r2"])
async def test_conditional_batch_server_flush_records_revision_without_second_flush(
    api: DriveApi, revision: str | None
) -> None:
    import json

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    batch_route = respx.post(f"{FS_URL}/batch").mock(
        return_value=httpx.Response(200, json={"revision": revision})
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "unnecessary"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            async with batch_scope(api, fs, if_revision="previous", flush=True) as batch:
                batch.write_text("result.txt", "hello")
                assert batch.last_flush is None
            assert batch.last_flush is not None and batch.last_flush.revision == revision
        assert fs.last_flush == batch.last_flush
    assert json.loads(batch_route.calls.last.request.content) == {
        "ops": [{"op": "write", "path": "/dir/result.txt", "content": "aGVsbG8="}],
        "ifRevision": "previous",
        "flush": True,
    }
    assert flush.call_count == 0


@respx.mock
async def test_write_after_flushed_batch_is_flushed_at_scope_exit(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/batch").mock(return_value=httpx.Response(200, json={"revision": "r1"}))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r2"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            async with batch_scope(api, fs, flush=True) as batch:
                batch.write_text("first", "a")
            assert batch.last_flush.revision == "r1"
            await api.call(fs.write_text, path="/later", text="b")
        assert fs.last_flush.revision == "r2"
    assert flush.call_count == 1


@respx.mock
async def test_caught_conditional_batch_conflict_does_not_flush(api: DriveApi) -> None:
    from vercel.drives import DriveRevisionConflictError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    batch_route = respx.post(f"{FS_URL}/batch").mock(
        return_value=httpx.Response(
            409,
            json={
                "error": {
                    "code": "revision_conflict",
                    "pending": True,
                    "appliedOps": 1,
                }
            },
        )
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "other"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(DriveRevisionConflictError) as error:
                async with batch_scope(api, fs, if_revision="old", flush=True) as batch:
                    batch.write_text("report", "data")
            assert error.value.pending is True and batch.last_flush is None
        assert fs.last_flush is None
    assert batch_route.call_count == 1 and flush.call_count == 0


@respx.mock
async def test_caught_unknown_write_outcome_is_not_treated_as_confirmed(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    write = respx.post(f"{FS_URL}/write").mock(side_effect=httpx.ReadError("connection lost"))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(httpx.ReadError):
                await api.call(fs.write_bytes, path="/a", data=b"maybe landed")
        assert fs.last_flush is None
    assert write.call_count == 1 and flush.call_count == 0


def test_batch_flush_does_not_cover_overlapping_success() -> None:
    import anyio

    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.filesystem import DriveFsFlushResult

    async def exercise() -> None:
        started = anyio.Event()
        release = anyio.Event()
        done = anyio.Event()

        class FakeCore:
            flush_calls = 0

            async def batch(self, *args: object, **kwargs: object) -> DriveFsFlushResult:
                started.set()
                await release.wait()
                return DriveFsFlushResult(revision="batch")

            async def write_bytes(self, *args: object, **kwargs: object) -> None:
                pass

            async def flush(self) -> DriveFsFlushResult:
                self.flush_calls += 1
                return DriveFsFlushResult(revision="scope")

        core = FakeCore()
        fs = DriveFilesystem(core)  # type: ignore[arg-type]

        async def run_batch() -> None:
            async with fs.batch(flush=True) as batch:
                batch.write_text("file", "batch")
            done.set()

        async with anyio.create_task_group() as tasks:
            async with fs:
                tasks.start_soon(run_batch)
                await started.wait()
                await fs.write_bytes("/overlap", b"data")
                release.set()
                await done.wait()
        assert core.flush_calls == 1
        assert fs.last_flush is not None and fs.last_flush.revision == "scope"

    for backend in ("asyncio", "trio"):
        anyio.run(exercise, backend=backend)


@respx.mock
async def test_caught_conflict_can_be_followed_by_explicit_drive_wide_flush(api: DriveApi) -> None:
    from vercel.drives import DriveRevisionConflictError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(
        return_value=httpx.Response(
            409, json={"error": {"code": "revision_conflict", "pending": True}}
        )
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "chosen"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(DriveRevisionConflictError):
                await api.call(fs.write_text, path="report", text="data", if_revision="old")
            result = await api.call(fs.flush)
            assert result.revision == "chosen"
        assert fs.last_flush == result
    assert flush.call_count == 1


@respx.mock
async def test_prior_explicit_flush_is_not_rolled_back_on_body_exception(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "r1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(RuntimeError, match="later failure"):
            async with managed(api, fs):
                await api.call(fs.write_text, path="report", text="written")
                await api.call(fs.flush)
                raise RuntimeError("later failure")
        assert fs.last_flush.revision == "r1"
    assert flush.call_count == 1


@respx.mock
async def test_caught_partially_applied_batch_is_confirmed_work(api: DriveApi) -> None:
    from vercel.drives import DriveNoSpaceError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/batch").mock(
        return_value=httpx.Response(
            409, json={"error": {"code": "ENOSPC", "opIndex": 1, "appliedOps": 1}}
        )
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "partial"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(DriveNoSpaceError) as error:
                async with batch_scope(api, fs) as batch:
                    batch.write_text("first", "applied")
                    batch.write_text("second", "failed")
            assert error.value.applied_ops == 1
        assert fs.last_flush.revision == "partial"
    assert flush.call_count == 1


@respx.mock
async def test_caught_batch_error_with_confirmed_server_flush_does_not_flush_again(
    api: DriveApi,
) -> None:
    from vercel.drives import DriveThrottledError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/batch").mock(
        return_value=httpx.Response(
            503, json={"error": {"code": "throttled", "appliedOps": 1, "revision": "r1"}}
        )
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "unexpected"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(DriveThrottledError) as error:
                async with batch_scope(api, fs, flush=True) as batch:
                    batch.write_text("first", "committed")
            assert error.value.revision == "r1" and batch.last_flush is None
        assert fs.last_flush.revision == "r1"
    assert flush.call_count == 0


@respx.mock
async def test_caught_partially_applied_import_is_confirmed_work(api: DriveApi) -> None:
    from vercel.drives import DriveNoSpaceError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/import").mock(
        return_value=httpx.Response(409, json={"error": {"code": "ENOSPC", "entriesApplied": 2}})
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "partial"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(DriveNoSpaceError) as error:
                await api.call(fs.import_archive, content=b"tar")
            assert error.value.entries_applied == 2
        assert fs.last_flush.revision == "partial"
    assert flush.call_count == 1


def test_scope_does_not_flush_while_explicit_flush_is_in_flight() -> None:
    import anyio

    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.filesystem import DriveFsFlushResult

    async def exercise() -> None:
        started = anyio.Event()
        release = anyio.Event()

        class FakeCore:
            flush_calls = 0

            async def write_bytes(self, *args: object, **kwargs: object) -> None:
                pass

            async def flush(self) -> DriveFsFlushResult:
                self.flush_calls += 1
                started.set()
                await release.wait()
                return DriveFsFlushResult(revision="manual")

        core = FakeCore()
        fs = DriveFilesystem(core)  # type: ignore[arg-type]
        async with anyio.create_task_group() as tasks:
            try:
                with pytest.raises(RuntimeError, match="operations still in progress"):
                    async with fs:
                        await fs.write_bytes("/file", b"data")
                        tasks.start_soon(fs.flush)
                        await started.wait()
            finally:
                release.set()
        assert core.flush_calls == 1

    for backend in ("asyncio", "trio"):
        anyio.run(exercise, backend=backend)


async def test_body_exception_retains_its_cause_when_writer_abort_fails(api: DriveApi) -> None:
    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.sync_filesystem import SyncDriveFilesystem

    class FakeCore:
        async def flush(self) -> None:
            pytest.fail("scope must not flush")

    class FailingWriter:
        succeeded = False

        async def abort(self) -> None:
            raise RuntimeError("cannot abort writer")

    fs_type = SyncDriveFilesystem if api.sync else DriveFilesystem
    fs = fs_type(FakeCore())  # type: ignore[arg-type]
    root = KeyError("original cause")
    primary = ValueError("body failed")
    primary.__cause__ = root
    with pytest.raises(ValueError) as error:
        async with managed(api, fs):
            fs._state.writer_opened(FailingWriter())
            fs._state.writer_attempted()
            raise primary
    assert error.value is primary
    assert error.value.__cause__ is root
    assert any("cannot abort writer" in note for note in error.value.__notes__)


@respx.mock
@pytest.mark.parametrize("flush_in_batch", [False, True])
@pytest.mark.parametrize("reported_applied", [0, 1])
async def test_caught_conflict_revision_is_not_a_flush_result(
    api: DriveApi, flush_in_batch: bool, reported_applied: int
) -> None:
    from vercel.drives import DriveRevisionConflictError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    respx.post(f"{FS_URL}/batch").mock(
        return_value=httpx.Response(
            409,
            json={
                "error": {
                    "code": "revision_conflict",
                    "pending": True,
                    "appliedOps": reported_applied,
                    "revision": "not-a-flush",
                }
            },
        )
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "actually-flushed"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            await api.call(fs.write_text, path="/prior", text="confirmed")
            with pytest.raises(DriveRevisionConflictError):
                async with batch_scope(api, fs, flush=flush_in_batch, if_revision="old") as batch:
                    batch.write_text("report", "not applied")
            last_flush_before_exit = fs.last_flush
            assert last_flush_before_exit is None and batch.last_flush is None
        assert fs.last_flush.revision == "actually-flushed"
    assert flush.call_count == 1


@respx.mock
async def test_caught_partially_applied_mkdir_is_confirmed_work(api: DriveApi) -> None:
    from vercel.drives import DriveThrottledError

    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{FS_URL}/batch").mock(
        return_value=httpx.Response(503, json={"error": {"code": "throttled", "appliedOps": 1}})
    )
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "partial"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(DriveThrottledError) as error:
                await api.call(fs.mkdir, path="new-dir")
            assert error.value.applied_ops == 1
        assert fs.last_flush.revision == "partial"
    assert flush.call_count == 1


def test_overlapping_flushed_batches_do_not_need_another_flush() -> None:
    import anyio

    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.filesystem import DriveFsFlushResult

    async def exercise() -> None:
        started = anyio.Event()
        release = anyio.Event()
        done = anyio.Event()

        class FakeCore:
            batches = 0
            completed = 0
            flush_calls = 0

            async def batch(self, *args: object, **kwargs: object) -> DriveFsFlushResult:
                self.batches += 1
                if self.batches == 2:
                    started.set()
                await release.wait()
                return DriveFsFlushResult(revision="batch")

            async def flush(self) -> DriveFsFlushResult:
                self.flush_calls += 1
                return DriveFsFlushResult(revision="extra")

        core = FakeCore()
        fs = DriveFilesystem(core)  # type: ignore[arg-type]

        async def run_batch(name: str) -> None:
            async with fs.batch(flush=True) as batch:
                batch.write_text(name, "data")
            core.completed += 1
            if core.completed == 2:
                done.set()

        async with anyio.create_task_group() as tasks:
            async with fs:
                tasks.start_soon(run_batch, "one")
                tasks.start_soon(run_batch, "two")
                await started.wait()
                release.set()
                await done.wait()
        assert core.batches == 2 and core.flush_calls == 0

    for backend in ("asyncio", "trio"):
        anyio.run(exercise, backend=backend)


def test_failed_overlapping_write_does_not_dirty_flushed_batch() -> None:
    import anyio

    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.filesystem import DriveFsFlushResult

    async def exercise() -> None:
        batch_started = anyio.Event()
        write_started = anyio.Event()
        release_batch = anyio.Event()
        release_write = anyio.Event()
        batch_done = anyio.Event()
        write_done = anyio.Event()

        class FakeCore:
            flush_calls = 0

            async def batch(self, *args: object, **kwargs: object) -> DriveFsFlushResult:
                batch_started.set()
                await release_batch.wait()
                return DriveFsFlushResult(revision="batch")

            async def write_bytes(self, *args: object, **kwargs: object) -> None:
                write_started.set()
                await release_write.wait()
                raise RuntimeError("write failed")

            async def flush(self) -> DriveFsFlushResult:
                self.flush_calls += 1
                return DriveFsFlushResult(revision="extra")

        core = FakeCore()
        fs = DriveFilesystem(core)  # type: ignore[arg-type]

        async def run_batch() -> None:
            async with fs.batch(flush=True) as batch:
                batch.write_text("one", "data")
            batch_done.set()

        async def run_failed_write() -> None:
            with pytest.raises(RuntimeError, match="write failed"):
                await fs.write_bytes("/two", b"data")
            write_done.set()

        async with anyio.create_task_group() as tasks:
            async with fs:
                tasks.start_soon(run_batch)
                await batch_started.wait()
                tasks.start_soon(run_failed_write)
                await write_started.wait()
                release_batch.set()
                await batch_done.wait()
                release_write.set()
                await write_done.wait()
        assert core.flush_calls == 0

    for backend in ("asyncio", "trio"):
        anyio.run(exercise, backend=backend)


def test_batch_flush_overlapping_manual_flush_needs_no_extra_flush() -> None:
    import anyio

    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.filesystem import DriveFsFlushResult

    async def exercise() -> None:
        started = anyio.Event()
        release = anyio.Event()
        done = anyio.Event()

        class FakeCore:
            flush_calls = 0

            async def write_bytes(self, *args: object, **kwargs: object) -> None:
                pass

            async def batch(self, *args: object, **kwargs: object) -> DriveFsFlushResult:
                return DriveFsFlushResult(revision="batch")

            async def flush(self) -> DriveFsFlushResult:
                self.flush_calls += 1
                started.set()
                await release.wait()
                return DriveFsFlushResult(revision="manual")

        core = FakeCore()
        fs = DriveFilesystem(core)  # type: ignore[arg-type]

        async def manual_flush() -> None:
            await fs.flush()
            done.set()

        async with anyio.create_task_group() as tasks:
            async with fs:
                await fs.write_bytes("/first", b"data")
                tasks.start_soon(manual_flush)
                await started.wait()
                async with fs.batch(flush=True) as batch:
                    batch.write_text("next", "data")
                release.set()
                await done.wait()
        assert core.flush_calls == 1

    for backend in ("asyncio", "trio"):
        anyio.run(exercise, backend=backend)


@pytest.mark.parametrize("body_error", [False, True])
def test_cancellation_requested_before_scope_exit_prevents_automatic_flush(
    body_error: bool,
) -> None:
    import anyio

    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.filesystem import DriveFsFlushResult

    async def exercise() -> None:
        class FakeCore:
            flush_calls = 0

            async def write_bytes(self, *args: object, **kwargs: object) -> None:
                pass

            async def flush(self) -> DriveFsFlushResult:
                self.flush_calls += 1
                return DriveFsFlushResult(revision="unexpected")

        core = FakeCore()
        fs = DriveFilesystem(core)  # type: ignore[arg-type]
        try:
            with anyio.CancelScope() as cancel:
                async with fs:
                    await fs.write_bytes("/file", b"data")
                    cancel.cancel()
                    if body_error:
                        raise ValueError("body failed")
        except ValueError as exc:
            assert body_error and str(exc) == "body failed"
        else:
            assert not body_error
        assert cancel.cancel_called
        assert core.flush_calls == 0 and fs.last_flush is None

    for backend in ("asyncio", "trio"):
        anyio.run(exercise, backend=backend)
