"""Filesystem errors are selected from the server's code on every wire path."""

import io
from contextlib import asynccontextmanager
from types import SimpleNamespace

import anyio
import httpx2 as httpx
import pytest
from test_drive_file_handles import api
from test_drive_fs_api import Harness

import vercel.drives as drives
from vercel._internal.core.byte_stream import AsyncByteStreamRuntime, SyncByteStreamRuntime
from vercel._internal.core.http import AsyncTransport, SyncTransport
from vercel.drives import sync as sync_drives
from vercel.drives._internal.async_drive_file import AsyncDriveWriter, open_async_file
from vercel.drives._internal.drive_file_handles import WriterCore
from vercel.drives._internal.errors import DriveResponseError
from vercel.drives._internal.sync_drive_file import SyncDriveWriter, open_sync_file

# Includes every documented TypeScript code and `throttled`, documented by
# the server's batch/import endpoints as distinct from rate_limit_exceeded.
CODES = [
    ("ENOENT", drives.DriveFileNotFoundError),
    ("EEXIST", drives.DriveFileExistsError),
    ("ENOTDIR", drives.DriveNotADirectoryError),
    ("EISDIR", drives.DriveIsADirectoryError),
    ("ENOTEMPTY", drives.DriveDirectoryNotEmptyError),
    ("ENOSPC", drives.DriveNoSpaceError),
    ("EACCES", drives.DrivePermissionError),
    ("EROFS", drives.DriveReadOnlyError),
    ("ENOTSUP", drives.DriveNotSupportedError),
    ("EFBIG", drives.DriveFileTooLargeError),
    ("revision_conflict", drives.DriveRevisionConflictError),
    ("snapshot_deleted", drives.DriveSnapshotDeletedError),
    ("drive_busy", drives.DriveBusyError),
    ("not_ready", drives.DriveNotReadyError),
    ("unsupported_format", drives.DriveUnsupportedFormatError),
    ("range_not_satisfiable", drives.DriveRangeNotSatisfiableError),
    ("request_timeout", drives.DriveRequestTimeoutError),
    ("not_found", drives.DriveFsError),
    ("bad_request", drives.DriveBadRequestError),
    ("forbidden", drives.DriveForbiddenError),
    ("rate_limit_exceeded", drives.DriveRateLimitError),
    ("throttled", drives.DriveThrottledError),
    ("unknown", drives.DriveFsError),
    ("new_server_code", drives.DriveFsError),
]


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize(("code", "error_type"), CODES)
async def test_code_mapping_and_public_parity(
    sync: bool, code: str, error_type: type[Exception]
) -> None:
    body = {"error": {"code": code, "message": "server message"}}
    h = Harness(
        lambda request: httpx.Response(409, json=body, headers={"Retry-After": "4"}), sync=sync
    )
    try:
        with pytest.raises(error_type) as caught:
            await h.api.request("POST", "batch", json={"ops": []})
        error = caught.value
        if code == "drive_busy":
            assert isinstance(error, drives.DriveBusyError)
        else:
            assert type(error) is error_type
        assert isinstance(error, drives.DriveFsError)
        assert isinstance(error, drives.DriveApiError)
        assert error.code == code
        assert error.status == error.status_code == 409
        assert error.response.status_code == 409
        assert error.data == body
        assert error.retry_after == 4
        assert "server message" in str(error)
        assert getattr(sync_drives, error_type.__name__) is error_type
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize("pending", [True, False, None, "bad"])
async def test_revision_conflict_pending_and_no_invented_revision(
    sync: bool, pending: object
) -> None:
    fields: dict[str, object] = {"code": "revision_conflict"}
    if pending is not None:
        fields["pending"] = pending
    h = Harness(lambda request: httpx.Response(409, json={"error": fields}), sync=sync)
    try:
        with pytest.raises(drives.DriveRevisionConflictError) as caught:
            await h.api.request("POST", "write", content=b"data")
        assert caught.value.pending is (pending if isinstance(pending, bool) else None)
        assert caught.value.revision is None and not caught.value.revision_present
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize("body", [b"not json", b"[]", b'{"error":null}', b'{"error":{"code":42}}'])
async def test_malformed_error_falls_back(sync: bool, body: bytes) -> None:
    h = Harness(lambda request: httpx.Response(409, content=body), sync=sync)
    try:
        with pytest.raises(drives.DriveFsError) as caught:
            await h.api.request("POST", "write", content=b"data")
        assert type(caught.value) is drives.DriveFsError
        assert caught.value.code == "unknown"
        assert caught.value.response.content == body
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
async def test_batch_and_streaming_import_preserve_partial_progress(sync: bool) -> None:
    body = {
        "error": {
            "code": "throttled",
            "message": "busy",
            "opIndex": 3,
            "appliedOps": 2,
            "entriesApplied": 4,
            "revision": None,
        }
    }
    h = Harness(
        lambda request: httpx.Response(503, json=body, headers={"Retry-After": "2"}), sync=sync
    )

    class AsyncReader:
        def __init__(self) -> None:
            self.source = io.BytesIO(b"tar")

        async def read(self, size: int = -1) -> bytes:
            return self.source.read(size)

    try:
        with pytest.raises(drives.DriveThrottledError) as batch:
            await h.api.request("POST", "batch", json={"ops": []})
        reader = (
            SyncByteStreamRuntime.reader(io.BytesIO(b"tar"))
            if sync
            else AsyncByteStreamRuntime.reader(AsyncReader())
        )
        with pytest.raises(drives.DriveThrottledError) as imported:
            await h.api.import_archive(reader)
        for caught in (batch, imported):
            e = caught.value
            assert (e.op_index, e.applied_ops, e.entries_applied) == (3, 2, 4)
            assert e.revision_present and e.revision is None
            assert e.retry_after == 2 and e.data == body
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
async def test_stream_read_uses_factory_and_closes_response(sync: bool) -> None:
    h = Harness(lambda request: httpx.Response(404, json={"error": {"code": "ENOENT"}}), sync=sync)
    try:
        with pytest.raises(drives.DriveFileNotFoundError) as caught:
            await h.api.open_response("read")
        assert caught.value.response.is_closed
    finally:
        await h.close()


def test_sync_stream_write_outcomes_and_error_type() -> None:
    class Server(httpx.BaseTransport):
        response: httpx.Response

        def handle_request(self, request: httpx.Request) -> httpx.Response:
            request.read()
            return self.response

    server = Server()
    with httpx.Client(transport=server) as client:
        fs = api(SyncTransport(client))
        for status, body, expected, succeeded in [
            (200, b"{}", None, True),
            (200, b"not json", DriveResponseError, False),
            (
                409,
                b'{"error":{"code":"revision_conflict","pending":true}}',
                drives.DriveRevisionConflictError,
                False,
            ),
        ]:
            server.response = httpx.Response(status, content=body)
            closed: list[WriterCore] = []
            writer = open_sync_file(
                fs, "/file", "wb", on_close=closed.append, on_open=lambda _: None
            )
            assert isinstance(writer, SyncDriveWriter)
            assert not writer._core.succeeded
            if expected is None:
                with writer:
                    writer.write(b"content")
            else:
                with pytest.raises(expected):
                    with writer:
                        writer.write(b"content")
            assert writer._core.succeeded is succeeded
            assert closed == [writer._core] and closed[0].succeeded is succeeded


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_async_stream_write_outcomes_and_error_type(backend: str) -> None:
    class Server(httpx.AsyncBaseTransport):
        response: httpx.Response

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            await request.aread()
            return self.response

    async def run() -> None:
        server = Server()
        async with httpx.AsyncClient(transport=server) as client:
            fs = api(AsyncTransport(client))
            for status, body, expected, succeeded in [
                (200, b"{}", None, True),
                (200, b"not json", DriveResponseError, False),
                (409, b'{"error":{"code":"drive_busy"}}', drives.DriveBusyError, False),
            ]:
                server.response = httpx.Response(status, content=body)
                closed: list[WriterCore] = []
                writer = open_async_file(
                    fs, "/file", "wb", on_close=closed.append, on_open=lambda _: None
                )
                assert isinstance(writer, AsyncDriveWriter)
                assert not writer._core.succeeded
                if expected is None:
                    async with writer:
                        await writer.write(b"content")
                else:
                    with pytest.raises(expected):
                        async with writer:
                            await writer.write(b"content")
                assert writer._core.succeeded is succeeded
                assert closed == [writer._core] and closed[0].succeeded is succeeded

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_async_succeeded_remains_true_if_cleanup_fails(backend: str) -> None:
    class Request:
        async def finish(self) -> object:
            class Response:
                response = httpx.Response(200, json={})

                async def aclose(self) -> None:
                    raise RuntimeError("cleanup failed")

            return Response()

    class Api:
        _client = SimpleNamespace(response_error=DriveResponseError)

        async def open_write_stream(self, **kwargs: object) -> object:
            @asynccontextmanager
            async def stream():  # type: ignore[no-untyped-def]
                yield Request()

            return stream()

    async def run() -> None:
        closed: list[WriterCore] = []
        writer = open_async_file(
            Api(),  # type: ignore[arg-type]
            "/file",
            "wb",
            on_open=lambda _: None,
            on_close=closed.append,
        )
        assert isinstance(writer, AsyncDriveWriter)
        with pytest.raises(RuntimeError, match="cleanup failed"):
            async with writer:
                pass
        assert writer._core.succeeded is True
        assert closed == [writer._core] and closed[0].succeeded is True

    anyio.run(run, backend=backend)


def test_sync_succeeded_remains_true_if_cleanup_fails() -> None:
    class Request:
        async def finish(self) -> object:
            class Response:
                response = httpx.Response(200, json={})

                async def aclose(self) -> None:
                    raise RuntimeError("cleanup failed")

            return Response()

        async def abort(self) -> None:
            pass

    class Api:
        _client = SimpleNamespace(response_error=DriveResponseError)

        async def open_write_stream(self, **kwargs: object) -> object:
            @asynccontextmanager
            async def stream():  # type: ignore[no-untyped-def]
                yield Request()

            return stream()

    closed: list[WriterCore] = []
    writer = open_sync_file(
        Api(),  # type: ignore[arg-type]
        "/file",
        "wb",
        on_open=lambda _: None,
        on_close=closed.append,
    )
    assert isinstance(writer, SyncDriveWriter)
    with pytest.raises(RuntimeError, match="cleanup failed"):
        with writer:
            pass
    assert writer._core.succeeded is True
    assert closed == [writer._core] and closed[0].succeeded is True


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_async_cancel_before_response_is_not_success(backend: str) -> None:
    class Server(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            await anyio.sleep_forever()
            raise AssertionError("unreachable")

    async def run() -> None:
        closed: list[WriterCore] = []
        async with httpx.AsyncClient(transport=Server()) as client:
            writer = open_async_file(
                api(AsyncTransport(client)),
                "/file",
                "wb",
                on_open=lambda _: None,
                on_close=closed.append,
            )
            assert isinstance(writer, AsyncDriveWriter)
            await writer.__aenter__()
            with anyio.move_on_after(0.01) as scope:
                await writer.aclose()
            assert scope.cancel_called
            assert not writer._core.succeeded
            assert closed == [writer._core] and not closed[0].succeeded

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("sync", [False, True])
async def test_network_error_remains_distinct(sync: bool) -> None:
    def fail(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("offline", request=request)

    h = Harness(fail, sync=sync)
    try:
        with pytest.raises(httpx.ConnectError):
            await h.api.request("POST", "write", content=b"data")
    finally:
        await h.close()


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize("failure_type", [anyio.BrokenResourceError, anyio.ClosedResourceError])
@pytest.mark.parametrize("result", ["rejected", "premature_success", "transport_error"])
async def test_import_early_rejection_preserves_error_and_closes_response(
    sync: bool,
    failure_type: type[Exception],
    result: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from collections.abc import AsyncIterator

    class Stream:
        def __init__(self) -> None:
            self.response = (
                httpx.Response(409, json={"error": {"code": "revision_conflict", "pending": True}})
                if result == "rejected"
                else httpx.Response(200, json={})
            )
            self.closed = False

        async def aclose(self) -> None:
            self.closed = True
            self.response.close()

    stream = Stream()
    calls: list[str] = []
    original_error = failure_type()

    class Request:
        async def write(self, data: bytes) -> None:
            assert data == b"tar"
            calls.append("write")
            raise original_error

        async def finish(self) -> Stream:
            calls.append("finish")
            if result == "transport_error":
                raise httpx.ReadError("connection closed")
            return stream

    @asynccontextmanager
    async def request_stream(*args: object, **kwargs: object) -> AsyncIterator[Request]:
        try:
            yield Request()
        finally:
            calls.append("exit")

    class AsyncReader:
        def __init__(self) -> None:
            self.source = io.BytesIO(b"tar")

        async def read(self, size: int = -1) -> bytes:
            return self.source.read(size)

    h = Harness(lambda request: pytest.fail("unexpected transport request"), sync=sync)
    monkeypatch.setattr(h.api._client._transport, "request_stream", request_stream)
    reader = (
        SyncByteStreamRuntime.reader(io.BytesIO(b"tar"))
        if sync
        else AsyncByteStreamRuntime.reader(AsyncReader())
    )
    expected = (
        drives.DriveRevisionConflictError
        if result == "rejected"
        else failure_type
        if result == "premature_success"
        else httpx.ReadError
    )
    try:
        with pytest.raises(expected) as caught:
            await h.api.import_archive(reader)
        if result == "rejected":
            assert isinstance(caught.value, drives.DriveRevisionConflictError)
            assert caught.value.pending is True
        elif result == "premature_success":
            assert caught.value is original_error
        assert calls == ["write", "finish", "exit"]
        assert stream.closed is (result != "transport_error")
    finally:
        await h.close()


def test_sync_premature_success_does_not_mark_writer_succeeded() -> None:
    class Response:
        response = httpx.Response(200, json={})

        async def aclose(self) -> None:
            pass

    class Request:
        async def write(self, data: bytes) -> None:
            raise anyio.BrokenResourceError()

        async def finish(self) -> Response:
            return Response()

        async def abort(self) -> None:
            pass

    class Api:
        _client = SimpleNamespace(response_error=DriveResponseError)

        async def open_write_stream(self, **kwargs: object) -> object:
            @asynccontextmanager
            async def stream():  # type: ignore[no-untyped-def]
                yield Request()

            return stream()

    writer = open_sync_file(Api(), "/file", "wb")  # type: ignore[arg-type]
    assert isinstance(writer, SyncDriveWriter)
    with pytest.raises(anyio.BrokenResourceError):
        with writer:
            writer.write(b"data")
    assert not writer._core.succeeded


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_async_premature_success_does_not_mark_writer_succeeded(backend: str) -> None:
    class Response:
        response = httpx.Response(200, json={})

        async def aclose(self) -> None:
            pass

    class Request:
        async def write(self, data: bytes) -> None:
            raise anyio.BrokenResourceError()

        async def finish(self) -> Response:
            return Response()

    class Api:
        _client = SimpleNamespace(response_error=DriveResponseError)

        async def open_write_stream(self, **kwargs: object) -> object:
            @asynccontextmanager
            async def stream():  # type: ignore[no-untyped-def]
                yield Request()

            return stream()

    async def run() -> None:
        writer = open_async_file(Api(), "/file", "wb")  # type: ignore[arg-type]
        assert isinstance(writer, AsyncDriveWriter)
        with pytest.raises(anyio.BrokenResourceError):
            async with writer:
                await writer.write(b"data")
        assert not writer._core.succeeded

    anyio.run(run, backend=backend)


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize("code", ["ENOSPC", "drive_busy", "rate_limit_exceeded", "new_code"])
async def test_pending_is_exposed_only_on_revision_conflicts(sync: bool, code: str) -> None:
    body = {"error": {"code": code, "pending": True, "appliedOps": 1}}
    h = Harness(lambda request: httpx.Response(409, json=body), sync=sync)
    try:
        with pytest.raises(drives.DriveFsError) as caught:
            await h.api.request("POST", "batch", json={"ops": []})
        assert not hasattr(caught.value, "pending")
        assert caught.value.applied_ops == 1
        assert caught.value.data == body
    finally:
        await h.close()


def test_revision_conflict_owns_pending_when_constructed_directly() -> None:
    response = httpx.Response(409, json={"error": {"pending": True}})
    error = drives.DriveRevisionConflictError(response)
    assert error.pending is True
    assert error.code == "unknown"
    assert error.data == {"error": {"pending": True}}


@pytest.mark.parametrize("pending", [None, 0, 1, [], {}])
def test_revision_conflict_rejects_non_boolean_pending_values(pending: object) -> None:
    response = httpx.Response(
        409, json={"error": {"code": "revision_conflict", "pending": pending}}
    )
    error = drives.DriveRevisionConflictError(response)
    assert error.pending is None
    assert error.data == {"error": {"code": "revision_conflict", "pending": pending}}
