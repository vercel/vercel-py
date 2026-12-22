"""Low-level wire access to the Drives filesystem API.

This layer returns HTTP responses rather than interpreting successful payloads.
A returned streaming response belongs to the caller, who must consume or close it.
"""

from collections.abc import Awaitable, Callable, Mapping
from typing import Any, TypeVar, cast

import anyio
from httpx2 import Response
from httpx2._types import QueryParamTypes

from vercel._internal.core.byte_stream import ReadableByteStream
from vercel._internal.core.http import (
    BytesBody,
    JSONBody,
    RawBody,
    ReadResponsePolicy,
    RequestBody,
    StreamingResponse,
)
from vercel._internal.core.url import format_url_path
from vercel.drives._internal.api_client import DriveApiClient, _user_agent
from vercel.drives._internal.errors import DriveCredentialsError
from vercel.drives._internal.fs_errors import DriveFsError, drive_fs_error
from vercel.drives._internal.options import DriveCredentials
from vercel.drives._internal.retry import RETRIES, _is_retryable, _retry_delay

_READ_OPS = frozenset({"capabilities", "stat", "list", "read"})
_OPERATIONS = _READ_OPS | {"export", "write", "rm", "rename", "batch", "flush", "import"}
_ResultT = TypeVar("_ResultT")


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

    async def write_byte_stream(
        self, content: object, *, params: Mapping[str, Any] | None = None
    ) -> Response:
        """Send a pull-based body once, leaving its source with the caller."""
        self._ensure_open()
        credentials = await self._resolve_credentials()
        response = await self._client._transport.send(
            "POST",
            self._url("write"),
            token=credentials.token,
            params=self._query(credentials, params),
            body=RawBody(content),
            headers={"user-agent": _user_agent(), "content-type": "application/octet-stream"},
            timeout=self._client._request_timeout,
            read_response=ReadResponsePolicy.ALWAYS,
        )
        if not response.is_success:
            raise drive_fs_error(response)
        return response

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
