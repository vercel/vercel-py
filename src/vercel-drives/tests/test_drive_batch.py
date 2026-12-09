"""Isolated staging contexts shared by the sync and async Drive facades."""

import inspect
import json
import posixpath
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import PurePosixPath
from typing import Any, cast

import httpx2 as httpx
import pytest

from vercel.drives._internal.async_batch import DriveBatch
from vercel.drives._internal.batch import BatchCore
from vercel.drives._internal.errors import DriveResponseError
from vercel.drives._internal.filesystem import FilesystemCore, RemotePath
from vercel.drives._internal.fs_api import DriveFilesystemAPI, DriveFsError
from vercel.drives._internal.sync_batch import SyncDriveBatch


class FakeAPI:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.fail = False

    async def request(self, method: str, operation: str, *, json: object) -> httpx.Response:
        request = httpx.Request(method, f"https://example.test/{operation}", json=json)
        self.requests.append(request)
        if self.fail:
            raise DriveFsError(
                httpx.Response(
                    500,
                    request=request,
                    json={"error": {"code": "ENOSPC", "opIndex": 1, "appliedOps": 1}},
                )
            )
        return httpx.Response(200, request=request, json={})


def resolve_path(path: RemotePath) -> str:
    return posixpath.normpath(posixpath.join("/cwd", str(path)))


def create_batch(sync: bool, api: FakeAPI) -> DriveBatch | SyncDriveBatch:
    core = FilesystemCore(cast(DriveFilesystemAPI, api), DriveResponseError)

    async def submit(ops: Sequence[Mapping[str, Any]]) -> None:
        await core.batch(ops)

    cls = SyncDriveBatch if sync else DriveBatch
    return cls(submit=submit, resolve_path=resolve_path)


@asynccontextmanager
async def context(batch: DriveBatch | SyncDriveBatch) -> AsyncIterator[BatchCore]:
    if isinstance(batch, SyncDriveBatch):
        with batch:
            yield batch
    else:
        async with batch:
            yield batch


@pytest.fixture(params=[False, True], ids=["async", "sync"])
def sync(request: pytest.FixtureRequest) -> bool:
    return request.param


async def test_ordered_single_request_with_synchronous_staging(sync: bool) -> None:
    api = FakeAPI()
    batch = create_batch(sync, api)
    async with context(batch) as staged:
        dynamic = cast(Any, staged)
        assert dynamic.mkdir("dir", mode=0o755) is None
        assert dynamic.mkdir("standalone", recursive=False) is None
        assert (
            dynamic.write_text(PurePosixPath("dir/é"), "café", encoding="latin-1", mode=0o600)
            is None
        )
        mutable = bytearray(b"binary")
        assert dynamic.write_bytes("bytes", mutable) is None
        mutable[:] = b"edited"
        assert dynamic.rename(source="dir/é", destination="/new") is None
        assert dynamic.remove("dir", recursive=True) is None
        assert api.requests == []

    assert len(api.requests) == 1
    assert json.loads(api.requests[0].content) == {
        "ops": [
            {"op": "mkdir", "path": "/cwd/dir", "parents": True, "mode": "755"},
            {"op": "mkdir", "path": "/cwd/standalone", "parents": False},
            {"op": "write", "path": "/cwd/dir/é", "content": "Y2Fm6Q==", "mode": "600"},
            {"op": "write", "path": "/cwd/bytes", "content": "YmluYXJ5"},
            {"op": "rename", "from": "/cwd/dir/é", "to": "/new"},
            {"op": "rm", "path": "/cwd/dir", "recursive": True},
        ],
        "flush": False,
    }


async def test_rename_mapping_uses_internal_path_keys(sync: bool) -> None:
    submitted: list[Sequence[Mapping[str, Any]]] = []

    async def submit(ops: Sequence[Mapping[str, Any]]) -> None:
        submitted.append(ops)

    cls = SyncDriveBatch if sync else DriveBatch
    async with context(cls(submit=submit, resolve_path=resolve_path)) as batch:
        batch.rename(source="old", destination="new")
    assert submitted == [[{"op": "rename", "old_path": "/cwd/old", "new_path": "/cwd/new"}]]


async def test_empty_exception_and_single_use(sync: bool) -> None:
    api = FakeAPI()
    batch = create_batch(sync, api)
    with pytest.raises(RuntimeError, match="inside"):
        batch.write_bytes("x", b"")
    async with context(batch):
        with pytest.raises(RuntimeError, match="only be entered once"):
            async with context(batch):
                pass
    assert api.requests == []
    with pytest.raises(RuntimeError, match="only be entered once"):
        async with context(batch):
            pass
    with pytest.raises(RuntimeError, match="inside"):
        batch.remove("x")

    failed = create_batch(sync, api)
    with pytest.raises(LookupError, match="body"):
        async with context(failed) as staged:
            staged.write_bytes("x", b"hello")
            raise LookupError("body")
    assert api.requests == []
    with pytest.raises(RuntimeError, match="only be entered once"):
        async with context(failed):
            pass


async def test_validation_and_fifty_operation_limit(sync: bool) -> None:
    api = FakeAPI()
    batch = create_batch(sync, api)
    async with context(batch) as staged:
        with pytest.raises(TypeError, match="bytes-like"):
            staged.write_bytes("x", "not bytes")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="text must be str"):
            staged.write_text("x", b"not text")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="mode must be an integer"):
            staged.write_bytes("x", b"x", mode=True)
        with pytest.raises(ValueError, match="mode must be between"):
            staged.mkdir("x", mode=0o1000)
        with pytest.raises(TypeError, match="recursive"):
            staged.remove("x", recursive=None)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="recursive"):
            staged.mkdir("x", recursive=1)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="NUL"):
            staged.rename("x", "bad\x00path")
        with pytest.raises(TypeError, match="missing_ok"):
            staged.remove("x", missing_ok=True)  # type: ignore[call-arg]
        for index in range(50):
            staged.remove(str(index))
        with pytest.raises(ValueError, match="50"):
            staged.remove("overflow")
    assert len(api.requests) == 1
    assert len(json.loads(api.requests[0].content)["ops"]) == 50


async def test_write_limit_and_body_limit_are_enforced_before_submission(sync: bool) -> None:
    api = FakeAPI()
    batch = create_batch(sync, api)
    largest = b"x" * (7 * 1024 * 1024 // 2)
    async with context(batch) as staged:
        with pytest.raises(ValueError, match="3.5 MiB"):
            staged.write_bytes("too-big", largest + b"x")
        with pytest.raises(ValueError, match="3.5 MiB"):
            staged.write_text("too-big", "é" * (len(largest) // 2 + 1))
        for index in range(3):
            staged.write_bytes(str(index), largest)
        with pytest.raises(ValueError, match="16 MiB"):
            staged.write_bytes("fourth", largest)
    assert len(api.requests) == 1
    assert len(api.requests[0].content) <= 16 * 1024 * 1024
    assert len(json.loads(api.requests[0].content)["ops"]) == 3


async def test_exact_json_size_boundary(sync: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    api = FakeAPI()
    # The path includes non-ASCII and escaped bytes, exposing serialization differences.
    payload = {"ops": [{"op": "rm", "path": '/cwd/é"', "recursive": False}], "flush": False}
    wire_size = len(httpx.Request("POST", "https://example.test", json=payload).content)
    monkeypatch.setattr("vercel.drives._internal.batch._MAX_BODY_BYTES", wire_size)
    async with context(create_batch(sync, api)) as staged:
        staged.remove('é"')
        with pytest.raises(ValueError, match="16 MiB"):
            staged.remove("another")
    assert len(api.requests[0].content) == wire_size
    monkeypatch.setattr("vercel.drives._internal.batch._MAX_BODY_BYTES", wire_size - 1)
    with pytest.raises(ValueError, match="16 MiB"):
        async with context(create_batch(sync, api)) as staged:
            staged.remove('é"')
    assert len(api.requests) == 1


async def test_partial_server_error_propagates_without_retry(sync: bool) -> None:
    api = FakeAPI()
    api.fail = True
    batch = create_batch(sync, api)
    with pytest.raises(DriveFsError) as error:
        async with context(batch) as staged:
            staged.write_text("one", "1")
            staged.write_text("two", "2")
    assert (error.value.code, error.value.op_index, error.value.applied_ops) == ("ENOSPC", 1, 1)
    assert len(api.requests) == 1
    with pytest.raises(RuntimeError, match="only be entered once"):
        async with context(batch):
            pass


def test_write_signatures_match_sandbox() -> None:
    positional = inspect.Parameter.POSITIONAL_OR_KEYWORD
    keyword = inspect.Parameter.KEYWORD_ONLY
    required = inspect.Parameter.empty
    signatures = {
        "write_bytes": [
            ("self", positional, required),
            ("path", positional, required),
            ("data", positional, required),
            ("mode", keyword, None),
        ],
        "write_text": [
            ("self", positional, required),
            ("path", positional, required),
            ("text", positional, required),
            ("encoding", keyword, "utf-8"),
            ("errors", keyword, "strict"),
            ("mode", keyword, None),
        ],
    }
    for name, expected in signatures.items():
        signature = inspect.signature(getattr(BatchCore, name))
        assert [(p.name, p.kind, p.default) for p in signature.parameters.values()] == expected
        assert signature.return_annotation is None
