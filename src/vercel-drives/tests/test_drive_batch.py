"""Drive batch submission, lifecycle and server errors."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import PurePosixPath
from typing import Any
from unittest.mock import AsyncMock

import httpx2 as httpx
import pytest
from conftest import DRIVES_URL, DriveApi, drive_json

import vendor.respx as respx
from vercel.drives import (
    DriveBatch,
    DriveFileTooLargeError,
    DriveResponseError,
    DriveRevisionConflictError,
)
from vercel.drives._internal.scope import resolve_path

BATCH_URL = f"{DRIVES_URL}/cache/fs/batch"


@asynccontextmanager
async def context(batch: Any) -> AsyncIterator[Any]:
    if isinstance(batch, DriveBatch):
        async with batch:
            yield batch
    else:
        with batch:
            yield batch


@respx.mock
async def test_guarded_batch_stages_once_and_reports_flush(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    route = respx.post(BATCH_URL).mock(
        side_effect=[
            httpx.Response(200, json={}),
            httpx.Response(200, json={"revision": "new"}),
            httpx.Response(200, json={"revision": None}),
        ]
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        async with context(fs.batch(if_revision="")) as b:
            b.mkdir("dir", mode=0o755)
            b.write_text(PurePosixPath("dir/é"), "café", encoding="latin-1", mode=0o600)
            mutable = bytearray(b"binary")
            b.write_bytes("bytes", mutable)
            mutable[:] = b"edited"
            b.rename(source="dir/é", destination="/new")
            b.remove("dir", recursive=True)
            assert not route.called
        assert b.last_flush is None
        assert json.loads(route.calls.last.request.content) == {
            "ops": [
                {"op": "mkdir", "path": "/dir", "parents": True, "mode": "755"},
                {"op": "write", "path": "/dir/é", "content": "Y2Fm6Q==", "mode": "600"},
                {"op": "write", "path": "/bytes", "content": "YmluYXJ5"},
                {"op": "rename", "from": "/dir/é", "to": "/new"},
                {"op": "rm", "path": "/dir", "recursive": True},
            ],
            "flush": False,
            "ifRevision": "",
        }
        for revision in ("new", None):
            async with context(fs.batch(flush=True, if_revision="old")) as b:
                b.remove("new")
                assert b.last_flush is None
            assert b.last_flush is not None and b.last_flush.revision == revision
            assert json.loads(route.calls.last.request.content) == {
                "ops": [{"op": "rm", "path": "/new", "recursive": False}],
                "flush": True,
                "ifRevision": "old",
            }
    assert route.call_count == 3


@respx.mock
async def test_failed_batches_never_retry_or_publish_a_revision(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    route = respx.post(BATCH_URL).mock(
        side_effect=[
            httpx.Response(409, json={"error": {"code": "revision_conflict", "pending": True}}),
            httpx.Response(200, json={}),
        ]
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        for error in (DriveRevisionConflictError, DriveResponseError):
            b = fs.batch(flush=True, if_revision="stale")
            with pytest.raises(error):
                async with context(b):
                    b.remove("x")
            assert b.last_flush is None
            with pytest.raises(RuntimeError, match="only be entered once"):
                async with context(b):
                    pass
    assert route.call_count == 2


async def test_empty_and_cancelled_batches_are_single_use() -> None:
    submit = AsyncMock()
    batch = DriveBatch(submit, resolve_path, flush=True)
    with pytest.raises(RuntimeError, match="inside"):
        batch.remove("x")
    async with batch:
        with pytest.raises(RuntimeError, match="only be entered once"):
            async with batch:
                pass
    with pytest.raises(RuntimeError, match="inside"):
        batch.remove("x")
    cancelled = DriveBatch(submit, resolve_path, flush=True)
    with pytest.raises(asyncio.CancelledError):
        async with cancelled:
            cancelled.remove("x")
            raise asyncio.CancelledError()
    submit.assert_not_awaited()


async def test_invalid_operations_are_not_staged() -> None:
    submit = AsyncMock()
    async with DriveBatch(submit, resolve_path) as b:
        with pytest.raises(ValueError, match="components"):
            b.rename("x", "dir/../escape")
        with pytest.raises(ValueError, match="NUL"):
            b.remove("bad\x00path")
        with pytest.raises(ValueError, match="mode"):
            b.mkdir("x", mode=0o1000)
        b.remove("valid")
    submit.assert_awaited_once_with(
        [{"op": "rm", "path": "/valid", "recursive": False}], flush=False, if_revision=None
    )


@respx.mock
async def test_batch_limits_are_enforced_by_the_server(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    route = respx.post(BATCH_URL).respond(
        413, json={"error": {"code": "EFBIG", "message": "report exceeds the Drive limit"}}
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(DriveFileTooLargeError, match="report exceeds the Drive limit") as exc:
            async with context(fs.batch()) as batch:
                for i in range(50):
                    batch.mkdir(str(i))
                batch.write_bytes("report", bytes(12 * 1024 * 1024))
                assert not route.called
    assert route.call_count == 1
    assert len(route.calls.last.request.content) > 16 * 1024 * 1024
    assert exc.value.status_code == 413
    assert exc.value.code == "EFBIG"
