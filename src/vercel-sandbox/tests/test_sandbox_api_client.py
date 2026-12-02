import json
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace

import anyio
import httpx2 as httpx
import pytest
from httpx2._types import HeaderTypes, QueryParamTypes
from pydantic import ValidationError
from sandbox_fixtures import COMMAND_STREAM_HEADERS, command_stream_item

from vercel._internal.core.http import (
    NO_READ_TIMEOUT,
    NO_TIMEOUT,
    BaseTransport,
    BytesBody,
    JSONBody,
    ReadResponsePolicy,
    RequestBody,
    RequestTimeout,
    StreamingRequest,
    StreamingResponse,
)
from vercel._internal.core.url import format_url_path
from vercel.sandbox._internal.api_client import (
    PLATFORM,
    VERSION,
    SandboxApiClient,
    _WriteFilesUpload,
)
from vercel.sandbox._internal.errors import SandboxApiError, SandboxResponseError
from vercel.sandbox._internal.options import SandboxCredentials
from vercel.sandbox._internal.process_output import ProcessOutputRouter


class InvalidJsonTransport(BaseTransport):
    def __init__(self) -> None:
        self.paths: list[str] = []

    async def send(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        params: QueryParamTypes | None = None,
        body: RequestBody = None,
        headers: HeaderTypes | None = None,
        timeout: RequestTimeout = None,
        follow_redirects: bool | None = None,
        stream: bool = False,
        read_response: ReadResponsePolicy = ReadResponsePolicy.NEVER,
    ) -> httpx.Response:
        self.paths.append(path)
        return httpx.Response(
            200,
            content=b"not-json",
            request=httpx.Request(method, path),
        )


class JsonTransport(BaseTransport):
    def __init__(self, data: object) -> None:
        self.data = data

    async def send(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        params: QueryParamTypes | None = None,
        body: RequestBody = None,
        headers: HeaderTypes | None = None,
        timeout: RequestTimeout = None,
        follow_redirects: bool | None = None,
        stream: bool = False,
        read_response: ReadResponsePolicy = ReadResponsePolicy.NEVER,
    ) -> httpx.Response:
        return httpx.Response(200, json=self.data, request=httpx.Request(method, path))


class RecordingJsonTransport(JsonTransport):
    def __init__(self, data: object) -> None:
        super().__init__(data)
        self.request: tuple[str, str, str | None, QueryParamTypes | None, RequestBody] | None = None
        self.timeout: RequestTimeout = None
        self.headers: httpx.Headers | None = None

    async def send(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        params: QueryParamTypes | None = None,
        body: RequestBody = None,
        headers: HeaderTypes | None = None,
        timeout: RequestTimeout = None,
        follow_redirects: bool | None = None,
        stream: bool = False,
        read_response: ReadResponsePolicy = ReadResponsePolicy.NEVER,
    ) -> httpx.Response:
        self.request = (method, path, token, params, body)
        self.timeout = timeout
        self.headers = httpx.Headers(headers)
        return await super().send(
            method,
            path,
            token=token,
            params=params,
            body=body,
            headers=headers,
            timeout=timeout,
            follow_redirects=follow_redirects,
            stream=stream,
            read_response=read_response,
        )


class _CompletedResponse(StreamingResponse):
    def __init__(
        self,
        response: httpx.Response,
        *,
        lines: tuple[str, ...] = (),
        chunks: tuple[bytes, ...] = (),
    ) -> None:
        self.response = response
        self.closed = False
        self.lines = lines
        self._chunks = iter((*(line.encode() + b"\n" for line in lines), *chunks))

    async def __anext__(self) -> bytes:
        try:
            return next(self._chunks)
        except StopIteration:
            raise StopAsyncIteration from None

    async def aiter_lines(self):  # type: ignore[no-untyped-def]
        for line in self.lines:
            yield line

    async def aclose(self) -> None:
        self.closed = True


class _CompletedRequest(StreamingRequest):
    def __init__(self, response: _CompletedResponse) -> None:
        self.response = response

    async def write(self, data: bytes) -> None:
        raise NotImplementedError

    async def finish(self) -> StreamingResponse:
        return self.response

    async def abort(self) -> None:
        raise NotImplementedError


class RecordingStreamTransport(JsonTransport):
    def __init__(self, *, records: tuple[object, ...] = ()) -> None:
        super().__init__({})
        self.records = records
        self.timeout: RequestTimeout = None
        self.headers: httpx.Headers | None = None

    async def open_response_stream(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        params: QueryParamTypes | None = None,
        body: RequestBody = None,
        headers: HeaderTypes | None = None,
        timeout: RequestTimeout = None,
        follow_redirects: bool | None = None,
        read_response: ReadResponsePolicy = ReadResponsePolicy.NON_SUCCESS_ONLY,
        chunk_size: int | None = None,
    ) -> StreamingResponse:
        self.timeout = timeout
        self.headers = httpx.Headers(headers)
        response = httpx.Response(
            200, headers=COMMAND_STREAM_HEADERS, request=httpx.Request(method, path)
        )
        return _CompletedResponse(
            response, chunks=tuple(command_stream_item(record) for record in self.records)
        )


class RecordingUploadTransport(JsonTransport):
    def __init__(self) -> None:
        super().__init__({})
        self.headers: httpx.Headers | None = None

    @asynccontextmanager
    async def request_stream(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        params: QueryParamTypes | None = None,
        headers: HeaderTypes | None = None,
        timeout: RequestTimeout = None,
        follow_redirects: bool | None = None,
        read_response: ReadResponsePolicy = ReadResponsePolicy.NON_SUCCESS_ONLY,
        response_chunk_size: int | None = None,
    ) -> AsyncIterator[StreamingRequest]:
        self.headers = httpx.Headers(headers)
        response = httpx.Response(200, request=httpx.Request(method, path))
        yield _CompletedRequest(_CompletedResponse(response))


def _sandbox_client(transport: BaseTransport) -> SandboxApiClient:
    async def credentials_factory() -> SandboxCredentials:
        return SandboxCredentials(
            token="token",
            team_id="team_123",
            project_id="prj_123",
        )

    return SandboxApiClient(
        base_url="https://sandbox.test",
        credentials_factory=credentials_factory,
        transport=transport,
        file_transfer_timeout=timedelta(minutes=5),
    )


def _command_response(*, exit_code: int | None) -> dict[str, object]:
    return {
        "command": {
            "id": "cmd_1",
            "name": "python",
            "args": [],
            "cwd": "/vercel/sandbox",
            "sessionId": "sbx_1",
            "exitCode": exit_code,
            "startedAt": 1,
        }
    }


def _base_user_agent() -> str:
    return f"vercel-sandbox/{VERSION} (Python/{sys.version}; {PLATFORM.system}/{PLATFORM.machine})"


@pytest.mark.parametrize(
    ("python_version", "platform_system", "platform_machine", "agent_name", "expected"),
    [
        ("3.12.0", "Linux", "x86_64", None, "vercel-sandbox/3.4.0 (Python/3.12.0; Linux/x86_64)"),
        (
            "3.13.2",
            "Darwin",
            "arm64",
            "claude-code_2-1-247_agent",
            "vercel-sandbox/3.4.0 agent/claude-code_2-1-247_agent (Python/3.13.2; Darwin/arm64)",
        ),
    ],
)
async def test_request_user_agent_serializes_fields(
    monkeypatch: pytest.MonkeyPatch,
    python_version: str,
    platform_system: str,
    platform_machine: str,
    agent_name: str | None,
    expected: str,
) -> None:
    from vercel.sandbox._internal import api_client

    monkeypatch.setattr(api_client, "VERSION", "3.4.0")
    monkeypatch.setattr(api_client, "sys", SimpleNamespace(version=python_version))
    monkeypatch.setattr(
        api_client,
        "PLATFORM",
        SimpleNamespace(system=platform_system, machine=platform_machine),
    )
    monkeypatch.setattr(api_client, "detect_agent_name", lambda: agent_name)
    monkeypatch.delenv("VERCEL_TELEMETRY_DISABLED", raising=False)
    monkeypatch.delenv("VERCEL_SANDBOX_TELEMETRY_DISABLED", raising=False)

    transport = RecordingJsonTransport(_command_response(exit_code=0))
    await _sandbox_client(transport).get_command(session_id="sbx_1", command_id="cmd_1")

    assert transport.headers is not None
    assert transport.headers["user-agent"] == expected


@pytest.mark.parametrize(
    "disabled_variable",
    ["VERCEL_TELEMETRY_DISABLED", "VERCEL_SANDBOX_TELEMETRY_DISABLED"],
)
async def test_request_user_agent_honors_opt_out(
    monkeypatch: pytest.MonkeyPatch, disabled_variable: str
) -> None:
    monkeypatch.setenv("AI_AGENT", "codex")
    monkeypatch.delenv("VERCEL_TELEMETRY_DISABLED", raising=False)
    monkeypatch.delenv("VERCEL_SANDBOX_TELEMETRY_DISABLED", raising=False)
    monkeypatch.setenv(disabled_variable, "1")

    transport = RecordingJsonTransport(_command_response(exit_code=0))
    await _sandbox_client(transport).get_command(session_id="sbx_1", command_id="cmd_1")

    assert transport.headers is not None
    assert transport.headers["user-agent"] == _base_user_agent()


async def test_request_uses_agent_from_process_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AI_AGENT", "claude-code_2-1-247_agent")
    monkeypatch.delenv("VERCEL_TELEMETRY_DISABLED", raising=False)
    monkeypatch.delenv("VERCEL_SANDBOX_TELEMETRY_DISABLED", raising=False)

    transport = RecordingJsonTransport(_command_response(exit_code=0))
    await _sandbox_client(transport).get_command(session_id="sbx_1", command_id="cmd_1")

    assert transport.headers is not None
    expected = _base_user_agent().replace(
        " (Python/", " agent/claude-code_2-1-247_agent (Python/", 1
    )
    assert transport.headers["user-agent"] == expected


async def test_stream_and_upload_user_agents(monkeypatch: pytest.MonkeyPatch) -> None:
    from vercel.sandbox._internal import api_client

    monkeypatch.setattr(api_client, "detect_agent_name", lambda: "codex")
    monkeypatch.delenv("VERCEL_TELEMETRY_DISABLED", raising=False)
    monkeypatch.delenv("VERCEL_SANDBOX_TELEMETRY_DISABLED", raising=False)

    stream_transport = RecordingStreamTransport()
    response = await _sandbox_client(stream_transport).open_read_response(
        session_id="sbx_1", path="file.txt"
    )
    await response.aclose()

    upload_transport = RecordingUploadTransport()
    async with _sandbox_client(upload_transport).write_files_request(session_id="sbx_1"):
        pass

    expected = _base_user_agent().replace(" (Python/", " agent/codex (Python/", 1)
    assert stream_transport.headers is not None
    assert upload_transport.headers is not None
    assert stream_transport.headers["user-agent"] == expected
    assert upload_transport.headers["user-agent"] == expected


async def test_waiting_for_command_disables_client_timeout() -> None:
    transport = RecordingJsonTransport(_command_response(exit_code=0))
    client = _sandbox_client(transport)

    await client.get_command(session_id="sbx_1", command_id="cmd_1", wait=True)

    assert transport.timeout is NO_TIMEOUT


async def test_polling_command_disables_read_timeout() -> None:
    transport = RecordingJsonTransport(_command_response(exit_code=None))
    client = _sandbox_client(transport)

    await client.get_command(session_id="sbx_1", command_id="cmd_1", wait=False)

    assert transport.timeout is NO_READ_TIMEOUT


async def test_run_process_disables_client_timeout() -> None:
    transport = RecordingStreamTransport(
        records=(
            _command_response(exit_code=None),
            _command_response(exit_code=0),
        )
    )
    client = _sandbox_client(transport)

    await client.run_process(
        session_id="sbx_1",
        command="python",
        output_router=ProcessOutputRouter(stdout=None, stderr=None, capture_output=False),
    )

    assert transport.timeout is NO_TIMEOUT


async def test_command_logs_disable_client_timeout() -> None:
    transport = RecordingStreamTransport(
        records=(
            {"stream": "stdout", "data": "café\n"},
            {"stream": "stderr", "data": "雪\n"},
        )
    )
    client = _sandbox_client(transport)

    events = [
        (event.stream, event.data)
        async for event in client.command_logs(
            session_id="sbx_1", command_id="cmd_1", sleep=anyio.sleep
        )
    ]

    assert transport.timeout is NO_TIMEOUT
    assert events == [("stdout", "café\n".encode()), ("stderr", "雪\n".encode())]


async def test_file_read_uses_file_transfer_timeout() -> None:
    transport = RecordingStreamTransport()
    client = _sandbox_client(transport)

    response = await client.open_read_response(session_id="sbx_1", path="large.bin")
    await response.aclose()

    assert transport.timeout == timedelta(minutes=5)


async def test_invalid_json_response_raises_response_error(mock_env_clear: None) -> None:
    transport = InvalidJsonTransport()
    client = _sandbox_client(transport)

    with pytest.raises(SandboxResponseError):
        await client.get_sandbox(name="preview")
    assert transport.paths == ["https://sandbox.test/v2/sandboxes/preview"]


@pytest.mark.parametrize("status", [204, 400])
async def test_write_files_upload_finish_closes_stream(status: int) -> None:
    raw_response = httpx.Response(
        status,
        json={"error": {"message": "upload failed"}},
        request=httpx.Request("POST", "https://sandbox.test/upload"),
    )
    stream = _CompletedResponse(raw_response)
    upload = _WriteFilesUpload(_CompletedRequest(stream))

    if status < 400:
        await upload.finish()
    else:
        with pytest.raises(SandboxApiError):
            await upload.finish()

    assert stream.closed


def test_format_url_path_quotes_placeholder_values() -> None:
    assert format_url_path(
        "v2/sandboxes/{name}/{command_id}",
        name="name/with spaces",
        command_id="cmd?x=1",
    ) == ("v2/sandboxes/name%2Fwith%20spaces/cmd%3Fx%3D1")


async def test_fork_sandbox_encodes_source_query_and_overrides() -> None:
    transport = RecordingJsonTransport(
        {
            "sandbox": {
                "name": "forked",
                "currentSessionId": "sbx_fork",
                "status": "running",
            },
            "session": {
                "id": "sbx_fork",
                "sourceSandboxName": "forked",
                "projectId": "prj_other",
                "status": "running",
            },
        }
    )
    client = _sandbox_client(transport)

    result = await client.fork_sandbox(
        source_sandbox="source/with spaces",
        project_id="prj_other",
        name="forked",
        ports=[],
        execution_time_limit=timedelta(seconds=12.5),
        image="team/project/image:v1",
        persistent=False,
        env={},
        tags={},
    )

    assert result.name == "forked"
    assert transport.request is not None
    method, path, token, params, body = transport.request
    assert method == "POST"
    assert path == "https://sandbox.test/v2/sandboxes/source%2Fwith%20spaces/fork"
    assert token == "token"
    assert params == {"teamId": "team_123", "projectId": "prj_other"}
    assert isinstance(body, JSONBody)
    assert body.data == {
        "name": "forked",
        "ports": [],
        "timeout": 12500,
        "image": "team/project/image:v1",
        "persistent": False,
        "env": {},
        "tags": {},
        "mounts": {},
    }


@pytest.mark.parametrize(
    ("delete_orphan_snapshots", "expected_params"),
    [
        (False, {"teamId": "team_123", "projectId": "prj_123"}),
        (
            True,
            {
                "teamId": "team_123",
                "projectId": "prj_123",
                "deleteOrphanSnapshots": "true",
            },
        ),
    ],
)
async def test_destroy_sandbox_forwards_delete_orphan_snapshots(
    delete_orphan_snapshots: bool,
    expected_params: dict[str, str],
) -> None:
    transport = RecordingJsonTransport(
        {"sandbox": {"name": "preview", "currentSessionId": "sbx_123"}}
    )
    client = _sandbox_client(transport)

    await client.destroy_sandbox(delete_orphan_snapshots=delete_orphan_snapshots, name="preview")

    assert transport.request is not None
    method, path, _, params, _ = transport.request
    assert method == "DELETE"
    assert path == "https://sandbox.test/v2/sandboxes/preview"
    assert params == expected_params


async def test_private_parameters_are_forwarded_to_sandbox_api() -> None:
    response = {
        "sandbox": {
            "name": "preview",
            "currentSessionId": "sbx_123",
            "status": "running",
        },
        "session": {
            "id": "sbx_123",
            "sourceSandboxName": "preview",
            "projectId": "prj_123",
            "status": "running",
        },
    }
    transport = RecordingJsonTransport(response)
    client = _sandbox_client(transport)

    await client.create_sandbox(private_parameters={"__networkId": "network_123"})

    assert transport.request is not None
    body = transport.request[4]
    assert isinstance(body, BytesBody)
    assert json.loads(body.data)["__networkId"] == "network_123"

    await client.fork_sandbox(
        source_sandbox="preview",
        private_parameters={"__privateFeature": {"enabled": True}},
    )

    assert transport.request is not None
    body = transport.request[4]
    assert isinstance(body, JSONBody)
    assert body.data["__privateFeature"] == {"enabled": True}

    await client.get_sandbox(
        name="preview",
        private_parameters={"__includeSystemRoutes": True},
    )

    assert transport.request is not None
    params = transport.request[3]
    assert params == {
        "teamId": "team_123",
        "projectId": "prj_123",
        "resume": "false",
        "__includeSystemRoutes": True,
    }

    await client.update_sandbox(
        name="preview",
        private_parameters={"__interactive": True},
    )

    assert transport.request is not None
    method, path, _, params, body = transport.request
    assert method == "PATCH"
    assert path == "https://sandbox.test/v2/sandboxes/preview"
    assert params == {"teamId": "team_123", "projectId": "prj_123"}
    assert isinstance(body, JSONBody)
    assert body.data == {"__interactive": True}


async def test_stop_runtime_session_retains_sparse_sandbox_metadata() -> None:
    client = _sandbox_client(
        JsonTransport(
            {
                "session": {"id": "sbx_123", "status": "stopped"},
                "sandbox": {
                    "name": "preview",
                    "currentSessionId": "sbx_123",
                    "status": "stopped",
                },
            }
        )
    )

    result = await client.stop_runtime_session(session_id="sbx_123")

    assert result.session.status == "stopped"
    assert result.sandbox_attached
    assert result.sandbox is not None
    assert result.sandbox.current_session_id == "sbx_123"
    assert result.sandbox.project_id == "prj_123"
    assert result.sandbox.raw == {
        "name": "preview",
        "currentSessionId": "sbx_123",
        "status": "stopped",
    }
    assert not result.sandbox.routes_attached
    assert not result.sandbox.current_session_attached


async def test_stop_runtime_session_distinguishes_omitted_metadata() -> None:
    client = _sandbox_client(JsonTransport({"session": {"id": "sbx_123", "status": "stopped"}}))

    result = await client.stop_runtime_session(session_id="sbx_123")

    assert result.sandbox is None
    assert not result.sandbox_attached


async def test_stop_runtime_session_rejects_replacement_identity() -> None:
    client = _sandbox_client(JsonTransport({"session": {"id": "sbx_other", "status": "stopped"}}))

    with pytest.raises(SandboxResponseError, match="different session identity"):
        await client.stop_runtime_session(session_id="sbx_123")


async def test_process_preservation_requests_and_response_fields() -> None:
    create_transport = RecordingJsonTransport(
        {
            "sandbox": {
                "name": "preview",
                "currentSessionId": "sbx_123",
                "status": "running",
                "persistent": True,
                "processes": "preserve",
            },
            "session": {
                "id": "sbx_123",
                "sourceSandboxName": "preview",
                "projectId": "prj_123",
                "status": "running",
                "processesRestored": False,
            },
        }
    )
    created = await _sandbox_client(create_transport).create_sandbox(
        name="preview",
        persistent="processes",
    )

    assert created.persistent is True
    assert created.processes == "preserve"
    assert created.raw is not None
    assert created.raw["processes"] == "preserve"
    assert created.current_session is not None
    assert created.current_session.processes_restored is False
    assert create_transport.request is not None
    create_body = create_transport.request[4]
    assert isinstance(create_body, BytesBody)
    assert json.loads(create_body.data)["persistent"] == "processes"

    fork_transport = RecordingJsonTransport(
        {
            "sandbox": {
                "name": "forked",
                "currentSessionId": "sbx_fork",
                "status": "running",
                "persistent": True,
                "processes": "preserve",
            },
            "session": {
                "id": "sbx_fork",
                "sourceSandboxName": "forked",
                "projectId": "prj_123",
                "status": "running",
                "processesRestored": True,
            },
        }
    )
    forked = await _sandbox_client(fork_transport).fork_sandbox(
        source_sandbox="preview",
        name="forked",
        persistent="processes",
    )

    assert forked.processes == "preserve"
    assert forked.current_session is not None
    assert forked.current_session.processes_restored is True
    assert fork_transport.request is not None
    fork_body = fork_transport.request[4]
    assert isinstance(fork_body, JSONBody)
    assert fork_body.data["persistent"] == "processes"

    update_transport = RecordingJsonTransport(
        {
            "sandbox": {
                "name": "preview",
                "currentSessionId": "sbx_123",
                "status": "running",
                "persistent": True,
            },
        }
    )
    updated = await _sandbox_client(update_transport).update_sandbox(
        name="preview",
        persistent=True,
    )

    assert updated.persistent is True
    assert updated.processes is None
    assert update_transport.request is not None
    update_body = update_transport.request[4]
    assert isinstance(update_body, JSONBody)
    assert update_body.data == {"persistent": True}

    preserve_update_transport = RecordingJsonTransport(
        {
            "sandbox": {
                "name": "preview",
                "currentSessionId": "sbx_123",
                "status": "running",
                "persistent": True,
                "processes": "preserve",
            },
        }
    )
    preserved = await _sandbox_client(preserve_update_transport).update_sandbox(
        name="preview",
        persistent="processes",
    )

    assert preserved.processes == "preserve"
    assert preserve_update_transport.request is not None
    preserve_body = preserve_update_transport.request[4]
    assert isinstance(preserve_body, JSONBody)
    assert preserve_body.data == {"persistent": "processes"}


async def test_process_preservation_rejects_invalid_values() -> None:
    client = _sandbox_client(
        JsonTransport(
            {
                "sandbox": {
                    "name": "preview",
                    "currentSessionId": "sbx_123",
                    "processes": "invalid",
                }
            }
        )
    )

    with pytest.raises(ValidationError):
        await client.create_sandbox(persistent="keep")  # type: ignore[arg-type]

    with pytest.raises(ValidationError):
        await client.update_sandbox(name="preview", persistent="keep")  # type: ignore[arg-type]

    with pytest.raises(SandboxResponseError, match="expected shape"):
        await client.get_sandbox(name="preview")
