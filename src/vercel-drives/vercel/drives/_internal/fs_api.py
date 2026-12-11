"""Low-level wire access to the Drives filesystem API.

This layer returns HTTP responses rather than interpreting successful payloads.
A returned streaming response belongs to the caller, who must consume or close it.
"""

from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from typing import Any, TypeVar, cast

import anyio
from httpx2 import Response
from httpx2._types import QueryParamTypes

from vercel._internal.core.byte_stream import ReadableByteStream
from vercel._internal.core.http import (
    BytesBody,
    JSONBody,
    ReadResponsePolicy,
    RequestBody,
    StreamingRequest,
    StreamingResponse,
    extract_structured_error,
)
from vercel._internal.core.url import format_url_path
from vercel.drives._internal.api_client import DriveApiClient, _user_agent
from vercel.drives._internal.errors import DriveApiError, DriveBusyError, DriveCredentialsError
from vercel.drives._internal.options import DriveCredentials
from vercel.drives._internal.retry import RETRIES, _is_retryable, _retry_delay

_READ_OPS = frozenset({"capabilities", "stat", "list", "read"})
_OPERATIONS = _READ_OPS | {"export", "write", "rm", "rename", "batch", "flush", "import"}
_ResultT = TypeVar("_ResultT")


class DriveFsError(DriveApiError):
    """Filesystem error, including operation progress when supplied.

    Batch and import progress can accompany different error codes, so these
    fields are shared. ``data`` retains the complete response; progress fields
    are None if absent or invalid, and ``revision`` may also be null.
    """

    def __init__(self, response: Response) -> None:
        message, data = extract_structured_error(response)
        super().__init__(response, message, data=data)
        self.status = self.status_code
        self.code = self.code or "unknown"
        error = data.get("error") if isinstance(data, dict) else None
        fields = error if isinstance(error, dict) else {}
        self.op_index = _nonnegative_int(fields.get("opIndex"))
        self.applied_ops = _nonnegative_int(fields.get("appliedOps"))
        self.entries_applied = _nonnegative_int(fields.get("entriesApplied"))
        revision = fields.get("revision")
        self.revision_present = "revision" in fields and (
            revision is None or isinstance(revision, str)
        )
        self.revision = revision if isinstance(revision, str) else None


class DriveFileNotFoundError(DriveFsError):
    """The filesystem API returned ``ENOENT``."""


class DriveFileExistsError(DriveFsError):
    """The filesystem API returned ``EEXIST``."""


class DriveNotADirectoryError(DriveFsError):
    """The filesystem API returned ``ENOTDIR``."""


class DriveIsADirectoryError(DriveFsError):
    """The filesystem API returned ``EISDIR``."""


class DriveDirectoryNotEmptyError(DriveFsError):
    """The filesystem API returned ``ENOTEMPTY``."""


class DriveNoSpaceError(DriveFsError):
    """The filesystem API returned ``ENOSPC``."""


class DrivePermissionError(DriveFsError):
    """The filesystem API returned ``EACCES``."""


class DriveReadOnlyError(DriveFsError):
    """The filesystem API returned ``EROFS``."""


class DriveNotSupportedError(DriveFsError):
    """The filesystem API returned ``ENOTSUP``."""


class DriveFileTooLargeError(DriveFsError):
    """The filesystem API returned ``EFBIG``."""


class DriveRevisionConflictError(DriveFsError):
    """The requested revision does not match, or unflushed writes exist.

    ``pending`` is True for unflushed writes, False for a mismatched
    revision, and None when the server did not provide a valid value.
    """

    def __init__(self, response: Response) -> None:
        super().__init__(response)
        error = self.data.get("error") if isinstance(self.data, dict) else None
        pending = error.get("pending") if isinstance(error, dict) else None
        self.pending: bool | None = pending if isinstance(pending, bool) else None


class DriveSnapshotDeletedError(DriveFsError):
    """The filesystem API returned ``snapshot_deleted``."""


class _DriveFsBusyError(DriveFsError, DriveBusyError):
    """A busy error from the filesystem is also a filesystem error."""


class DriveNotReadyError(DriveFsError):
    """The filesystem API returned ``not_ready``."""


class DriveUnsupportedFormatError(DriveFsError):
    """The filesystem API returned ``unsupported_format``."""


class DriveRangeNotSatisfiableError(DriveFsError):
    """The filesystem API returned ``range_not_satisfiable``."""


class DriveRequestTimeoutError(DriveFsError):
    """The filesystem API returned ``request_timeout``."""


class DriveBadRequestError(DriveFsError):
    """The filesystem API returned ``bad_request``."""


class DriveForbiddenError(DriveFsError):
    """The filesystem API returned ``forbidden``."""


class DriveRateLimitError(DriveFsError):
    """The filesystem API returned ``rate_limit_exceeded``."""


class DriveThrottledError(DriveFsError):
    """The drive became too busy; a mutation may have partially succeeded."""


_FS_ERROR_TYPES: dict[str, type[DriveFsError]] = {
    "ENOENT": DriveFileNotFoundError,
    "EEXIST": DriveFileExistsError,
    "ENOTDIR": DriveNotADirectoryError,
    "EISDIR": DriveIsADirectoryError,
    "ENOTEMPTY": DriveDirectoryNotEmptyError,
    "ENOSPC": DriveNoSpaceError,
    "EACCES": DrivePermissionError,
    "EROFS": DriveReadOnlyError,
    "ENOTSUP": DriveNotSupportedError,
    "EFBIG": DriveFileTooLargeError,
    "revision_conflict": DriveRevisionConflictError,
    "snapshot_deleted": DriveSnapshotDeletedError,
    "drive_busy": _DriveFsBusyError,
    "not_ready": DriveNotReadyError,
    "unsupported_format": DriveUnsupportedFormatError,
    "range_not_satisfiable": DriveRangeNotSatisfiableError,
    "request_timeout": DriveRequestTimeoutError,
    "bad_request": DriveBadRequestError,
    "forbidden": DriveForbiddenError,
    "rate_limit_exceeded": DriveRateLimitError,
    "throttled": DriveThrottledError,
}


def drive_fs_error(response: Response) -> DriveFsError:
    """Map the response code, not its HTTP status, to a catchable error."""
    _, data = extract_structured_error(response)
    error = data.get("error") if isinstance(data, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    error_type = _FS_ERROR_TYPES.get(code, DriveFsError) if isinstance(code, str) else DriveFsError
    return error_type(response)


def _nonnegative_int(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


class DriveFilesystemAPI:
    """Authenticated filesystem requests over an existing Drive API client."""

    def __init__(
        self,
        client: DriveApiClient,
        ensure_open: Callable[[], None],
        drive: str,
        *,
        project_id: str,
    ) -> None:
        self._client = client
        self._ensure_open = ensure_open
        self._drive = drive
        self._project_id = project_id

    def _url(self, operation: str) -> str:
        if operation not in _OPERATIONS:
            raise ValueError(f"Unknown Drive filesystem operation: {operation}")
        path = format_url_path(
            "/v1/drives/{drive}/fs/{operation}", drive=self._drive, operation=operation
        )
        return f"{self._client._base_url}{path}"

    async def _resolve_credentials(self) -> DriveCredentials:
        credentials = await self._client._credentials_factory()
        if credentials.project_id != self._project_id:
            raise DriveCredentialsError(
                f"Drive {self._drive!r} belongs to project {self._project_id!r}, "
                f"but the credentials target project {credentials.project_id!r}"
            )
        return credentials

    @staticmethod
    def _query(credentials: DriveCredentials, params: Mapping[str, Any] | None) -> QueryParamTypes:
        query = {key: value for key, value in (params or {}).items() if value is not None}
        query.update(teamId=credentials.team_id, projectId=credentials.project_id)
        return cast(QueryParamTypes, query)

    async def _retry(self, operation: Callable[[], Awaitable[_ResultT]]) -> _ResultT:
        for failures in range(RETRIES + 1):
            try:
                return await operation()
            except Exception as error:
                if (
                    failures == RETRIES
                    or not _is_retryable(error)
                    or (
                        isinstance(error, DriveFsError)
                        and error.status_code == 503
                        and "retry-after" in error.response.headers
                    )
                ):
                    raise
                delay = _retry_delay(error, failures)
                if delay is None:
                    raise
            await self._client._sleep(delay)
        raise AssertionError("unreachable")

    async def request(
        self,
        method: str,
        operation: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: object = None,
        content: bytes | None = None,
    ) -> Response:
        """Send a buffered request. JSON and binary bodies are mutually exclusive."""
        self._ensure_open()
        url = self._url(operation)
        if json is not None and content is not None:
            raise ValueError("json and content cannot both be provided")
        credentials = await self._resolve_credentials()
        query_params = dict(params or {})
        if operation == "export":
            query_params["format"] = "tar"
        query = self._query(credentials, query_params)
        body: RequestBody = None
        headers = {"user-agent": _user_agent(), "content-type": "application/json"}
        if json is not None:
            body = JSONBody(json)
        elif content is not None:
            content_type = (
                "application/x-tar" if operation == "import" else "application/octet-stream"
            )
            headers["content-type"] = content_type
            body = BytesBody(content, content_type)

        async def send() -> Response:
            response = await self._client._transport.send(
                method,
                url,
                token=credentials.token,
                params=query,
                body=body,
                headers=headers,
                timeout=self._client._request_timeout,
                read_response=ReadResponsePolicy.ALWAYS,
            )
            if not response.is_success:
                raise drive_fs_error(response)
            return response

        if method.upper() == "GET" and operation in _READ_OPS:
            return await self._retry(send)
        return await send()

    async def open_response(
        self,
        operation: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> StreamingResponse:
        """Open a read or tar export response; caller must consume or close it.

        A read can retry before its response is handed to the caller. An export
        creates a snapshot and is never retried.
        """
        self._ensure_open()
        if operation not in {"read", "export"}:
            raise ValueError("only read and export support streaming responses")
        url = self._url(operation)
        credentials = await self._resolve_credentials()
        query_params = dict(params or {})
        if operation == "export":
            query_params["format"] = "tar"
        query = self._query(credentials, query_params)
        request_headers = {"user-agent": _user_agent(), "content-type": "application/json"}
        request_headers.update(headers or {})

        async def send() -> StreamingResponse:
            stream = await self._client._transport.open_response_stream(
                "GET",
                url,
                token=credentials.token,
                params=query,
                headers=request_headers,
                timeout=self._client._request_timeout,
                read_response=ReadResponsePolicy.NON_SUCCESS_ONLY,
            )
            if not stream.response.is_success:
                try:
                    raise drive_fs_error(stream.response)
                finally:
                    await stream.aclose()
            return stream

        return await self._retry(send) if operation == "read" else await send()

    async def open_write_stream(
        self, *, params: Mapping[str, Any] | None = None
    ) -> AbstractAsyncContextManager[StreamingRequest]:
        """Prepare a direct, unretried streaming write. Caller owns its scope."""
        self._ensure_open()
        credentials = await self._resolve_credentials()
        return self._client._transport.request_stream(
            "POST",
            self._url("write"),
            token=credentials.token,
            params=self._query(credentials, params),
            headers={"user-agent": _user_agent(), "content-type": "application/octet-stream"},
            timeout=self._client._request_timeout,
            read_response=ReadResponsePolicy.ALWAYS,
        )

    async def import_archive(
        self,
        content: bytes | ReadableByteStream,
        *,
        params: Mapping[str, Any] | None = None,
    ) -> Response:
        """Import bytes or an async-shaped readable stream, without retries.

        Sync callers can pass a reader normalized by SyncByteStreamRuntime;
        async callers can use AsyncByteStreamRuntime. Reader ownership stays with
        the caller. Stream uploads are sent incrementally in 64 KiB chunks.
        """
        if isinstance(content, bytes):
            return await self.request("POST", "import", params=params, content=content)
        self._ensure_open()
        url = self._url("import")
        credentials = await self._resolve_credentials()
        query = self._query(credentials, params)
        headers = {"user-agent": _user_agent(), "content-type": "application/x-tar"}
        async with self._client._transport.request_stream(
            "POST",
            url,
            token=credentials.token,
            params=query,
            headers=headers,
            timeout=self._client._request_timeout,
            read_response=ReadResponsePolicy.ALWAYS,
        ) as request:
            while True:
                chunk = await content.read(65536)
                if not isinstance(chunk, bytes):
                    raise TypeError("byte stream must return bytes")
                if not chunk:
                    break
                try:
                    await request.write(chunk)
                except (anyio.BrokenResourceError, anyio.ClosedResourceError) as write_error:
                    # An early rejection can close the body stream before its
                    # buffered HTTP error has been exposed by finish().
                    try:
                        stream = await request.finish()
                    except (anyio.BrokenResourceError, anyio.ClosedResourceError) as finish_error:
                        raise write_error from finish_error
                    try:
                        if not stream.response.is_success:
                            raise drive_fs_error(stream.response)
                    finally:
                        await stream.aclose()
                    raise
            stream = await request.finish()
            try:
                response = stream.response
                if not response.is_success:
                    raise drive_fs_error(response)
                return response
            finally:
                await stream.aclose()


__all__ = [
    "DriveFilesystemAPI",
    "DriveFsError",
    "drive_fs_error",
    "DriveFileNotFoundError",
    "DriveFileExistsError",
    "DriveNotADirectoryError",
    "DriveIsADirectoryError",
    "DriveDirectoryNotEmptyError",
    "DriveNoSpaceError",
    "DrivePermissionError",
    "DriveReadOnlyError",
    "DriveNotSupportedError",
    "DriveFileTooLargeError",
    "DriveRevisionConflictError",
    "DriveSnapshotDeletedError",
    "DriveBusyError",
    "DriveNotReadyError",
    "DriveUnsupportedFormatError",
    "DriveRangeNotSatisfiableError",
    "DriveRequestTimeoutError",
    "DriveBadRequestError",
    "DriveForbiddenError",
    "DriveRateLimitError",
    "DriveThrottledError",
]
