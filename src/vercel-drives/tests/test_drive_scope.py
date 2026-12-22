"""Managed and manual Drive filesystem scope behavior."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import anyio
import httpx2 as httpx
import pytest
from conftest import DRIVES_URL, DriveApi, drive_json
from hypothesis import given, settings, strategies as st

import vendor.respx as respx
from vercel.drives import (
    DriveCredentials,
    DriveCredentialsError,
    DriveFsError,
    DriveResponseError,
    DriveRevisionConflictError,
)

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


@respx.mock
async def test_open_file_uses_snapshot_ref(api: DriveApi) -> None:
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


@pytest.mark.parametrize("operation", ["batch", "import"])
@pytest.mark.parametrize("failure", ["lost", "malformed"])
@respx.mock
async def test_unknown_flushing_response_does_not_flush_again(
    api: DriveApi, operation: str, failure: str
) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    endpoint = "batch" if operation == "batch" else "import"
    route = respx.post(f"{FS_URL}/{endpoint}")
    expected_error: type[Exception]
    if failure == "lost":
        route.mock(side_effect=httpx.ReadError("connection lost"))
        expected_error = httpx.ReadError
    else:
        route.mock(return_value=httpx.Response(200, content=b"not-json"))
        expected_error = DriveResponseError
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "unexpected"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with managed(api, fs):
            with pytest.raises(expected_error):
                if operation == "batch":
                    async with batch_scope(api, fs, flush=True) as batch:
                        batch.mkdir("data")
                else:
                    await api.call(fs.import_archive, content=b"tar")
        assert fs.last_flush is None
    assert route.call_count == 1 and flush.call_count == 0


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


@settings(max_examples=50, deadline=None)
@given(
    sync=st.booleans(),
    operations=st.lists(st.sampled_from(["write", "conflict", "flush", "batch"]), max_size=10),
)
async def test_exit_flushes_only_writes_since_last_synchronization(
    sync: bool, operations: list[str]
) -> None:
    api = DriveApi(sync=sync)
    with respx.mock(assert_all_called=False) as router:
        router.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
        router.post(f"{FS_URL}/write", params__contains={"path": "/file"}).respond(200, json={})
        router.post(f"{FS_URL}/batch").respond(200, json={"revision": "batch"})
        flush = router.post(f"{FS_URL}/flush").respond(200, json={"revision": "explicit"})
        router.post(f"{FS_URL}/write", params__contains={"path": "/old"}).respond(
            409, json={"error": {"code": "revision_conflict", "pending": True}}
        )
        async with api.session():
            fs = (await api.call("get_drive", name_or_id="cache")).fs()
            async with managed(api, fs):
                for op in operations:
                    if op == "write":
                        await api.call(fs.write_text, path="file", text="updated")
                    elif op == "flush":
                        await api.call(fs.flush)
                    elif op == "batch":
                        async with batch_scope(api, fs, flush=True) as batch:
                            batch.mkdir("data")
                    else:
                        with pytest.raises(DriveRevisionConflictError):
                            await api.call(
                                fs.write_text, text="failed", path="old", if_revision="stale"
                            )
                assert flush.call_count == operations.count("flush")
            effective = [op for op in operations if op != "conflict"]
            assert flush.call_count == operations.count("flush") + (effective[-1:] == ["write"])


@respx.mock
async def test_batch_response_cannot_acknowledge_a_later_write() -> None:
    api = DriveApi(sync=False)
    started, release = anyio.Event(), anyio.Event()

    async def delayed_response(request: httpx.Request) -> httpx.Response:
        started.set()
        await release.wait()
        return httpx.Response(200, json={"revision": "batch"})

    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    respx.post(f"{FS_URL}/batch").mock(side_effect=delayed_response)
    respx.post(f"{FS_URL}/write").respond(200, json={})
    flush = respx.post(f"{FS_URL}/flush").respond(200, json={"revision": "later"})
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()

        async def submit() -> None:
            async with fs.batch(flush=True) as batch:
                batch.mkdir("first")

        async with fs, anyio.create_task_group() as tasks:
            tasks.start_soon(submit)
            await started.wait()
            await fs.write_bytes("later", b"data")
            release.set()
        assert flush.call_count == 1 and fs.last_flush.revision == "later"


@respx.mock
async def test_cancelled_exit_aborts_open_writer_without_flushing() -> None:
    api = DriveApi(sync=False)
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    respx.post(f"{FS_URL}/write").respond(200, json={})
    flush = respx.post(f"{FS_URL}/flush").respond(200, json={"revision": "unexpected"})
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with anyio.CancelScope() as cancel:
            async with fs:
                await fs.write_text("first", "done")
                writer = await fs.open("unfinished", "wb").__aenter__()
                await writer.write(b"partial")
                cancel.cancel()
                await anyio.lowlevel.checkpoint()
        assert writer.closed and not flush.called


@respx.mock
async def test_scope_cannot_synchronize_an_unfinished_write() -> None:
    api = DriveApi(sync=False)
    started, release = anyio.Event(), anyio.Event()

    async def delayed_write(request: httpx.Request) -> httpx.Response:
        started.set()
        await release.wait()
        return httpx.Response(200, json={})

    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    respx.post(f"{FS_URL}/write").mock(side_effect=delayed_write)
    flush = respx.post(f"{FS_URL}/flush").respond(200, json={"revision": "unexpected"})
    async with api.session(), anyio.create_task_group() as tasks:
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        try:
            with pytest.raises(RuntimeError, match="in progress"):
                async with fs:
                    tasks.start_soon(fs.write_bytes, "file", b"data")
                    await started.wait()
        finally:
            release.set()
    assert not flush.called


@respx.mock
async def test_pending_cancellation_prevents_flush_on_exceptional_exit() -> None:
    api = DriveApi(sync=False)
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    respx.post(f"{FS_URL}/write").respond(200, json={})
    flush = respx.post(f"{FS_URL}/flush").respond(200, json={"revision": "unexpected"})
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(ValueError, match="body failed"), anyio.CancelScope() as cancel:
            async with fs:
                await fs.write_text("file", "done")
                cancel.cancel()
                raise ValueError("body failed")
        assert not flush.called
