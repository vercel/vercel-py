"""Wire contract and lifecycle tests for the Drive filesystem client."""

import io
import json
from collections.abc import Callable
from typing import Any

import httpx2 as httpx
import pytest

from vercel._internal.core.byte_stream import AsyncByteStreamRuntime, SyncByteStreamRuntime
from vercel._internal.core.http import AsyncTransport, BaseTransport, SyncTransport
from vercel._internal.core.iter_coroutine import iter_coroutine
from vercel.drives._internal.api_client import DriveApiClient
from vercel.drives._internal.errors import DriveApiError
from vercel.drives._internal.fs_api import (
    DriveFilesystemAPI,
    DriveFsError,
    DriveRevisionConflictError,
)
from vercel.drives._internal.options import DriveCredentials


class Harness:
    def __init__(self, handler: Callable[[httpx.Request], httpx.Response], *, sync: bool) -> None:
        mock = httpx.MockTransport(handler)
        self.http: httpx.Client | httpx.AsyncClient
        transport: BaseTransport
        if sync:
            sync_client = httpx.Client(transport=mock)
            self.http = sync_client
            transport = SyncTransport(sync_client)
        else:
            async_client = httpx.AsyncClient(transport=mock)
            self.http = async_client
            transport = AsyncTransport(async_client)
        self.delays: list[float] = []
        self.credentials_calls = 0
        self.closed = False

        async def credentials() -> DriveCredentials:
            self.credentials_calls += 1
            return DriveCredentials("token", "team_1", "project_1")

        async def sleep(delay: float) -> None:
            self.delays.append(delay)

        def ensure_open() -> None:
            if self.closed:
                raise RuntimeError("session closed")

        self.api = DriveFilesystemAPI(
            DriveApiClient(
                base_url="https://drive.test",
                credentials_factory=credentials,
                transport=transport,
                sleep=sleep,
            ),
            ensure_open,
            "my drive/a?",
        )

    async def close(self) -> None:
        if isinstance(self.http, httpx.AsyncClient):
            await self.http.aclose()
        else:
            self.http.close()


def error(status: int, **details: Any) -> httpx.Response:
    return httpx.Response(status, json={"error": details})


@pytest.mark.parametrize("sync", [False, True])
async def test_scoping_paths_payloads_and_credentials(sync: bool) -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(200, json={"ok": True})

    h = Harness(handler, sync=sync)
    try:
        await h.api.request(
            "GET",
            "stat",
            params={
                "path": "/a b?",
                "ref": "snap",
                "teamId": "evil",
                "projectId": "evil",
                "cursor": None,
            },
        )
        await h.api.request(
            "POST",
            "write",
            params={"path": "/x", "mode": "644", "ifRevision": "rev"},
            content=b"\x00xyz",
        )
        await h.api.request(
            "POST",
            "batch",
            json={"ops": [{"op": "mkdir", "path": "/x", "parents": True}], "flush": True},
        )
        await h.api.import_archive(b"tar")
    finally:
        await h.close()
    assert h.credentials_calls == 4
    assert calls[0].url.raw_path.startswith(b"/v1/drives/my%20drive%2Fa%3F/fs/stat?")
    assert dict(calls[0].url.params) == {
        "teamId": "team_1",
        "projectId": "project_1",
        "path": "/a b?",
        "ref": "snap",
    }
    assert all(call.headers["authorization"] == "Bearer token" for call in calls)
    assert calls[0].headers["user-agent"].startswith("vercel-drives/")
    assert calls[1].headers["content-type"] == "application/octet-stream"
    assert calls[1].content == b"\x00xyz"
    assert dict(calls[1].url.params) == {
        "teamId": "team_1",
        "projectId": "project_1",
        "path": "/x",
        "mode": "644",
        "ifRevision": "rev",
    }
    assert json.loads(calls[2].content) == {
        "ops": [{"op": "mkdir", "path": "/x", "parents": True}],
        "flush": True,
    }
    assert calls[2].headers["content-type"] == "application/json"
    assert calls[3].headers["content-type"] == "application/x-tar"
    assert calls[3].content == b"tar"


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize(
    "operation,method",
    [("stat", "GET"), ("list", "GET"), ("read", "GET"), ("capabilities", "GET"), ("flush", "POST")],
)
async def test_reads_and_flush_retry(sync: bool, operation: str, method: str) -> None:
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return (
            error(500, code="server_error")
            if attempts < 3
            else httpx.Response(200, json={"revision": "rev"})
        )

    h = Harness(handler, sync=sync)
    try:
        result = await h.api.request(method, operation)
        assert result.json() == {"revision": "rev"}
        assert attempts == 3
        assert len(h.delays) == 2
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize(
    "operation,method",
    [
        ("write", "POST"),
        ("rm", "POST"),
        ("rename", "POST"),
        ("batch", "POST"),
        ("import", "POST"),
        ("export", "GET"),
    ],
)
async def test_mutations_and_export_are_never_retried(
    sync: bool, operation: str, method: str
) -> None:
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return error(
            500,
            code="failure",
            message="partial",
            opIndex=2,
            appliedOps=2,
            entriesApplied=3,
            revision=None,
        )

    h = Harness(handler, sync=sync)
    try:
        with pytest.raises(DriveFsError) as exc:
            await h.api.request(method, operation)
        assert isinstance(exc.value, DriveApiError)
        assert (exc.value.code, exc.value.status_code, exc.value.status) == ("failure", 500, 500)
        assert (exc.value.op_index, exc.value.applied_ops, exc.value.entries_applied) == (2, 2, 3)
        assert exc.value.revision is None and exc.value.revision_present
        assert exc.value.data == {
            "error": {
                "code": "failure",
                "message": "partial",
                "opIndex": 2,
                "appliedOps": 2,
                "entriesApplied": 3,
                "revision": None,
            }
        }
        assert attempts == 1 and not h.delays
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
async def test_503_with_retry_after_does_not_retry(sync: bool) -> None:
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(
            503, headers={"Retry-After": "4"}, json={"error": {"code": "not_ready"}}
        )

    h = Harness(handler, sync=sync)
    try:
        with pytest.raises(DriveFsError) as exc:
            await h.api.request("GET", "stat")
        assert exc.value.retry_after == 4
        assert attempts == 1 and not h.delays
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
async def test_stream_read_retries_closes_errors_and_preserves_range(sync: bool) -> None:
    calls: list[httpx.Request] = []
    responses: list[httpx.Response] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        response = (
            error(500, code="temporary") if len(calls) == 1 else httpx.Response(206, content=b"123")
        )
        responses.append(response)
        return response

    h = Harness(handler, sync=sync)
    try:
        stream = await h.api.open_response(
            "read", params={"path": "/file"}, headers={"range": "bytes=2-4"}
        )
        assert responses[0].is_closed
        assert stream.response.status_code == 206
        assert await stream.read() == b"123"
        assert stream.response.is_closed
        assert len(calls) == 2 and len(h.delays) == 1
        assert all(c.headers["range"] == "bytes=2-4" for c in calls)
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
async def test_export_scoping_and_error_close_no_retry(sync: bool) -> None:
    requests: list[httpx.Request] = []
    responses: list[httpx.Response] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        response = error(503, code="not_ready", message="later")
        responses.append(response)
        return response

    h = Harness(handler, sync=sync)
    try:
        with pytest.raises(DriveFsError) as exc:
            await h.api.open_response(
                "export", params={"path": "/", "since": "snap", "format": "zip"}
            )
        assert exc.value.code == "not_ready"
        assert responses[0].is_closed and len(requests) == 1
        assert dict(requests[0].url.params) == {
            "path": "/",
            "since": "snap",
            "format": "tar",
            "projectId": "project_1",
            "teamId": "team_1",
        }
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
async def test_streamed_import_success_and_partial_failure(sync: bool) -> None:
    requests: list[httpx.Request] = []
    responses: list[httpx.Response] = []
    archive = b"a" * 130000

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        response = (
            httpx.Response(200, json={"revision": "rev"})
            if len(requests) == 1
            else error(400, code="ENOSPC", entriesApplied=2)
        )
        responses.append(response)
        return response

    class AsyncReader:
        def __init__(self) -> None:
            self.source = io.BytesIO(archive)

        async def read(self, size: int = -1) -> bytes:
            return self.source.read(size)

    def reader() -> Any:
        return (
            SyncByteStreamRuntime.reader(io.BytesIO(archive))
            if sync
            else AsyncByteStreamRuntime.reader(AsyncReader())
        )

    h = Harness(handler, sync=sync)
    try:
        response = await h.api.import_archive(
            reader(), params={"path": "/target", "ifRevision": "rev1"}
        )
        assert response.json() == {"revision": "rev"}
        with pytest.raises(DriveFsError) as exc:
            await h.api.import_archive(reader())
        assert exc.value.entries_applied == 2
        assert responses[1].is_closed
        assert len(requests) == 2 and not h.delays
        assert requests[0].content == archive
        assert requests[0].headers["content-type"] == "application/x-tar"
        assert dict(requests[0].url.params) == {
            "teamId": "team_1",
            "projectId": "project_1",
            "path": "/target",
            "ifRevision": "rev1",
        }
    finally:
        await h.close()


def test_sync_streams_work_without_an_event_loop() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/read"):
            return error(404, code="ENOENT")
        return httpx.Response(200, json={"revision": None})

    h = Harness(handler, sync=True)
    try:
        with pytest.raises(DriveFsError) as exc:
            iter_coroutine(h.api.open_response("read"))
        assert exc.value.code == "ENOENT"
        result = iter_coroutine(
            h.api.import_archive(SyncByteStreamRuntime.reader(io.BytesIO(b"abc")))
        )
        assert result.json() == {"revision": None}
    finally:
        iter_coroutine(h.close())


async def test_closed_session_and_invalid_request_do_not_send() -> None:
    h = Harness(lambda request: pytest.fail("unexpected request"), sync=False)
    try:
        h.closed = True
        with pytest.raises(RuntimeError, match="session closed"):
            await h.api.request("GET", "stat")
        assert h.credentials_calls == 0
        h.closed = False
        with pytest.raises(ValueError):
            await h.api.open_response("write")
        with pytest.raises(ValueError):
            await h.api.request("POST", "batch", json={}, content=b"x")
        with pytest.raises(ValueError):
            await h.api.request("GET", "../../other")
        assert h.credentials_calls == 0
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize(
    "method,operation,retry",
    [
        ("GET", "stat", True),
        ("POST", "flush", True),
        ("POST", "write", False),
        ("GET", "export", False),
    ],
)
async def test_network_errors_follow_operation_retry_safety(
    sync: bool, method: str, operation: str, retry: bool
) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("unavailable", request=request)

    h = Harness(handler, sync=sync)
    try:
        with pytest.raises(httpx.ConnectError):
            await h.api.request(method, operation)
        assert calls == (3 if retry else 1)
        assert len(h.delays) == (2 if retry else 0)
    finally:
        await h.close()


async def test_conflict_and_unstructured_errors() -> None:
    responses = iter(
        [
            error(409, code="revision_conflict", message="conflict", pending=True, revision="r1"),
            httpx.Response(400, text="bad request"),
        ]
    )
    h = Harness(lambda request: next(responses), sync=False)
    try:
        with pytest.raises(DriveRevisionConflictError) as conflict:
            await h.api.request("POST", "batch", json={"ops": []})
        assert conflict.value.pending is True
        assert conflict.value.revision_present and conflict.value.revision == "r1"
        assert "conflict" in str(conflict.value)
        with pytest.raises(DriveFsError) as bad:
            await h.api.request("GET", "stat")
        assert bad.value.code == "unknown" and bad.value.data is None
        assert not bad.value.revision_present and "bad request" in str(bad.value)
    finally:
        await h.close()


async def test_export_stream_exposes_snapshot_header() -> None:
    h = Harness(
        lambda request: httpx.Response(
            200, headers={"Drive-Snapshot": "snap_1"}, content=b"archive"
        ),
        sync=False,
    )
    try:
        stream = await h.api.open_response("export")
        assert stream.response.headers["drive-snapshot"] == "snap_1"
        assert await stream.read() == b"archive"
        assert stream.response.is_closed
    finally:
        await h.close()


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_streaming_import_runs_on_anyio_backends(backend: str) -> None:
    import anyio

    class Reader:
        def __init__(self) -> None:
            self.source = io.BytesIO(b"archive")

        async def read(self, size: int = -1) -> bytes:
            await anyio.lowlevel.checkpoint()
            return self.source.read(size)

    async def exercise() -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            assert request.content == b"archive"
            return httpx.Response(200, json={"revision": "rev"})

        harness = Harness(handler, sync=False)
        try:
            response = await harness.api.import_archive(AsyncByteStreamRuntime.reader(Reader()))
            assert response.json() == {"revision": "rev"}
        finally:
            await harness.close()

    anyio.run(exercise, backend=backend)


async def test_not_modified_is_not_a_successful_file_response() -> None:
    h = Harness(lambda request: httpx.Response(304), sync=False)
    try:
        with pytest.raises(DriveFsError) as error:
            await h.api.open_response("read")
        assert error.value.status_code == 304
        with pytest.raises(DriveFsError) as error:
            await h.api.request("GET", "read")
        assert error.value.status_code == 304
    finally:
        await h.close()
