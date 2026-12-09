"""Public filesystem operations on both Drive surfaces."""

import inspect
import io
import json
from pathlib import PurePosixPath

import httpx2 as httpx
import pytest
from conftest import DRIVES_URL, SCOPE, DriveApi, drive_json

import vendor.respx as respx
from vercel.drives import DriveFsError, DriveResponseError

FS_URL = f"{DRIVES_URL}/cache/fs"


def entry(path: str, kind: str = "file") -> dict:
    return {"path": path, "type": kind, "size": 4, "mode": 0o644, "mtime": 10}


@respx.mock
async def test_filesystem_reads_and_paginated_listing(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    capabilities = respx.get(f"{FS_URL}/capabilities").mock(
        return_value=httpx.Response(
            200, json={"capabilities": {"writable": False, "maxFileSize": 123}}
        )
    )
    stat = respx.get(f"{FS_URL}/stat").mock(
        return_value=httpx.Response(
            200, json={"stat": {**entry("/link", "symlink"), "linkTarget": "/file"}}
        )
    )
    listing = respx.get(f"{FS_URL}/list").mock(
        side_effect=[
            httpx.Response(
                200, json={"entries": [entry("/a")], "pagination": {"count": 1, "next": "next"}}
            ),
            httpx.Response(
                200, json={"entries": [entry("/b")], "pagination": {"count": 1, "next": None}}
            ),
        ]
    )
    read = respx.get(f"{FS_URL}/read").mock(return_value=httpx.Response(200, content=b"hi\xc3\xa9"))
    async with api.session():
        drive = await api.call("get_drive", name_or_id="cache")
        fs = drive.fs()
        cap = await api.call(fs.capabilities, ref="snap")
        info = await api.call(fs.stat, path=PurePosixPath("/link"), ref="snap")
        entries = await api.call(fs.listdir, path="/", recursive=True, page_size=1, ref="snap")
        text = await api.call(fs.read_text, path="/file", ref="snap")
    assert (cap.writable, cap.max_file_size) == (False, 123)
    assert (info.type, info.link_target) == ("symlink", "/file")
    assert [item.path for item in entries] == ["a", "b"]
    assert text == "hié"
    assert dict(capabilities.calls.last.request.url.params) == {**SCOPE, "ref": "snap"}
    assert dict(stat.calls.last.request.url.params) == {**SCOPE, "path": "/link", "ref": "snap"}
    assert dict(listing.calls.last.request.url.params) == {
        **SCOPE,
        "path": "/",
        "recursive": "true",
        "limit": "1",
        "ref": "snap",
        "cursor": "next",
    }
    assert dict(read.calls.last.request.url.params) == {**SCOPE, "path": "/file", "ref": "snap"}


@respx.mock
async def test_filesystem_mutations_and_revision(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    write = respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    batch = respx.post(f"{FS_URL}/batch").mock(
        side_effect=[
            httpx.Response(200, json={}),
            httpx.Response(200, json={"revision": "rev2"}),
        ]
    )
    remove = respx.post(f"{FS_URL}/rm").mock(return_value=httpx.Response(200, json={}))
    rename = respx.post(f"{FS_URL}/rename").mock(return_value=httpx.Response(200, json={}))
    flush = respx.post(f"{FS_URL}/flush").mock(
        return_value=httpx.Response(200, json={"revision": "rev1"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        n = await api.call(fs.write_text, path="/a", text="hé", mode=0o600, if_revision="prev")
        await api.call(fs.mkdir, path="/dir", recursive=True, mode=0o755)
        if api.sync:
            with fs.batch() as b:
                b.write_bytes("/dir/a", b"abc")
                b.rename("/dir/a", "/b")
        else:
            async with fs.batch() as b:
                b.write_bytes("/dir/a", b"abc")
                b.rename("/dir/a", "/b")
        await api.call(fs.remove, path="/dir", recursive=True)
        await api.call(fs.rename, source="/a", destination="/c", if_revision="rev1")
        revision = await api.call(fs.flush)
    assert n is None and write.calls.last.request.content == "hé".encode()
    assert dict(write.calls.last.request.url.params) == {
        **SCOPE,
        "path": "/a",
        "mode": "600",
        "ifRevision": "prev",
    }
    assert json.loads(batch.calls[0].request.content) == {
        "ops": [{"op": "mkdir", "path": "/dir", "parents": True, "mode": "755"}],
        "flush": False,
    }
    assert json.loads(batch.calls[1].request.content) == {
        "ops": [
            {"op": "write", "path": "/dir/a", "content": "YWJj"},
            {"op": "rename", "from": "/dir/a", "to": "/b"},
        ],
        "flush": False,
    }
    assert revision.revision == "rev1"
    assert json.loads(remove.calls.last.request.content) == {"path": "/dir", "recursive": True}
    assert json.loads(rename.calls.last.request.content) == {
        "from": "/a",
        "to": "/c",
        "ifRevision": "rev1",
    }
    assert flush.call_count == 1


@respx.mock
async def test_streaming_read_export_import(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    read = respx.get(f"{FS_URL}/read").mock(return_value=httpx.Response(206, content=b"abcd"))
    export = respx.get(f"{FS_URL}/export").mock(
        return_value=httpx.Response(200, headers={"Drive-Snapshot": "snap1"}, content=b"tar bytes")
    )
    imported = respx.post(f"{FS_URL}/import").mock(
        return_value=httpx.Response(200, json={"revision": "rev"})
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        stream = fs.open_read("/a", start=2, end=5)
        assert read.call_count == 0
        if api.sync:
            with stream as f:
                assert f.read(2) == b"ab" and f.read() == b"cd"
            archive = fs.export(since="before")
            with archive.stream as f:
                assert f.read() == b"tar bytes"
            result = fs.import_archive(io.BytesIO(b"new tar"), path="/dst")
        else:
            async with stream as f:
                assert await f.read(2) == b"ab" and await f.read() == b"cd"
            archive = await fs.export(since="before")
            async with archive.stream as f:
                assert await f.read() == b"tar bytes"

            class Reader:
                async def read(self, size: int = -1) -> bytes:
                    return source.read(size)

            source = io.BytesIO(b"new tar")
            result = await fs.import_archive(Reader(), path="/dst")
        assert stream.closed and archive.stream.closed
    assert read.calls.last.request.headers["range"] == "bytes=2-5"
    assert archive.snapshot_id == "snap1" and result.revision == "rev"
    assert dict(export.calls.last.request.url.params) == {
        **SCOPE,
        "path": "/",
        "since": "before",
        "format": "tar",
    }
    assert imported.calls.last.request.content == b"new tar"
    assert imported.calls.last.request.headers["content-type"] == "application/x-tar"


@respx.mock
async def test_partial_errors_and_malformed_responses(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    batch = respx.post(f"{FS_URL}/batch").mock(
        return_value=httpx.Response(
            500, json={"error": {"code": "ENOSPC", "opIndex": 1, "appliedOps": 1}}
        )
    )
    respx.get(f"{FS_URL}/stat").mock(
        return_value=httpx.Response(200, json={"stat": {"path": "/broken"}})
    )
    respx.get(f"{FS_URL}/export").mock(return_value=httpx.Response(200, content=b"tar"))
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(DriveFsError) as error:
            if api.sync:
                with fs.batch() as b:
                    b.remove("/a")
            else:
                async with fs.batch() as b:
                    b.remove("/a")
        assert (error.value.code, error.value.op_index, error.value.applied_ops) == ("ENOSPC", 1, 1)
        with pytest.raises(DriveResponseError):
            await api.call(fs.stat, path="/broken")
        with pytest.raises(DriveResponseError):
            await api.call(fs.export)
    assert batch.call_count == 1


def test_sync_async_filesystem_signatures_match() -> None:
    from vercel.drives._internal.async_filesystem import DriveFilesystem
    from vercel.drives._internal.sync_filesystem import SyncDriveFilesystem

    for name in (
        "capabilities",
        "stat",
        "listdir",
        "read_bytes",
        "read_text",
        "write_bytes",
        "write_text",
        "mkdir",
        "remove",
        "rename",
        "batch",
        "flush",
        "open_read",
        "export",
        "import_archive",
    ):
        assert list(inspect.signature(getattr(DriveFilesystem, name)).parameters) == list(
            inspect.signature(getattr(SyncDriveFilesystem, name)).parameters
        )


@respx.mock
async def test_invalid_inputs_and_repeated_cursor(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    listing = respx.get(f"{FS_URL}/list").mock(
        return_value=httpx.Response(
            200, json={"entries": [entry("/a")], "pagination": {"count": 1, "next": "same"}}
        )
    )
    write = respx.post(f"{FS_URL}/write").mock(return_value=httpx.Response(200, json={}))
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(ValueError, match="components"):
            await api.call(fs.write_bytes, path="../outside", data=b"abc")
        with pytest.raises(ValueError, match="mode"):
            await api.call(fs.write_bytes, path="/a", data=b"abc", mode=0o1000)

        with pytest.raises(ValueError, match="end"):
            fs.open_read("/a", start=4, end=2)
        with pytest.raises(DriveResponseError, match="cursor"):
            await api.call(fs.listdir)
    assert not write.called
    assert listing.call_count == 2
