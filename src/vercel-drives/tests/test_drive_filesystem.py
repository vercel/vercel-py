"""Public filesystem operations on both Drive surfaces."""

import io
import json
from contextlib import AsyncExitStack
from pathlib import PurePosixPath

import httpx2 as httpx
import pytest
from conftest import DRIVES_URL, SCOPE, DriveApi, drive_json
from hypothesis import given, strategies as st

import vendor.respx as respx
from vercel.drives import DriveFsError, DriveResponseError
from vercel.drives._internal.scope import resolve_path

FS_URL = f"{DRIVES_URL}/cache/fs"


def entry(path: str, kind: str = "file") -> dict:
    return {"path": path, "type": kind, "size": 4, "mode": 0o644, "mtime": 10}


@respx.mock
async def test_public_filesystem_handle_types(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    async with api.session():
        drive = await api.call("get_drive", name_or_id="cache")
        fs = drive.fs()
        handles = {
            "DriveFilesystem": fs,
            "DriveBatch": fs.batch(),
            "DriveReadStream": fs.read_byte_stream("report.csv"),
            "DriveReader": fs.open("report.csv", "rb"),
            "DriveWriter": fs.open("report.csv", "wb"),
        }
        prefix = "Sync" if api.sync else ""
        for name, handle in handles.items():
            assert prefix + name in api.module.__all__
            assert type(handle) is getattr(api.module, prefix + name)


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
        stream = fs.read_byte_stream("a", cwd="/dir", ref="snapshot", start=2, end=5)
        assert not hasattr(fs, "open_read")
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
    assert dict(read.calls.last.request.url.params) == {
        **SCOPE,
        "path": "/dir/a",
        "ref": "snapshot",
    }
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
async def test_write_byte_stream_reader_and_iterable(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    write = respx.post(f"{FS_URL}/write").respond(200, json={})

    class SyncReader(io.BytesIO):
        def __iter__(self):  # type: ignore[no-untyped-def]
            pytest.fail("readers must not be iterated by line")

        def read(self, size: int | None = -1) -> bytes:
            assert size is not None and size > 0
            return super().read(size)

    class AsyncReader:
        def __init__(self) -> None:
            self.source = SyncReader(b"reader-data")

        async def read(self, size: int = -1) -> bytes:
            return self.source.read(size)

        def __aiter__(self):  # type: ignore[no-untyped-def]
            pytest.fail("readers must not be iterated by line")

    async def chunks():  # type: ignore[no-untyped-def]
        for chunk in (b"first", b"", b"second"):
            yield chunk

    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        source = SyncReader(b"reader-data") if api.sync else AsyncReader()
        assert (
            await api.call(
                fs.write_byte_stream,
                path="file",
                source=source,
                cwd="/dir",
                mode=0o640,
                if_revision="rev",
            )
            is None
        )
        if isinstance(source, SyncReader):
            assert not source.closed
        else:
            assert not source.source.closed
        assert (
            await api.call(
                fs.write_byte_stream,
                path="other",
                source=iter([b"first", b"", b"second"]) if api.sync else chunks(),
            )
            is None
        )
    assert write.calls[0].request.content == b"reader-data"
    assert write.calls[1].request.content == b"firstsecond"
    assert dict(write.calls[0].request.url.params) == {
        **SCOPE,
        "path": "/dir/file",
        "mode": "640",
        "ifRevision": "rev",
    }
    assert all(
        call.request.headers["content-type"] == "application/octet-stream" for call in write.calls
    )


@respx.mock
async def test_writable_file_stages_until_close_and_aborts_on_error(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    write = respx.post(f"{FS_URL}/write").respond(200, json={})
    credential_calls: list[bool] = []

    def credentials():  # type: ignore[no-untyped-def]
        from vercel.drives import DriveCredentials

        credential_calls.append(True)
        return DriveCredentials("token", "team_123", "prj_123")

    async with api.session(options=api.options(credentials_factory=credentials)):
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        before = len(credential_calls)
        async with AsyncExitStack() as stack:
            writer = fs.open("file", "wb", permissions=0o600, if_revision="rev")
            if api.sync:
                stack.enter_context(writer)
            else:
                await stack.enter_async_context(writer)
            await api.call(writer.write, data=b"staged")
            await api.call(writer.flush)
            assert not write.called and len(credential_calls) == before
        assert write.call_count == 1 and write.calls[0].request.content == b"staged"
        with pytest.raises(RuntimeError, match="body"):
            async with AsyncExitStack() as stack:
                writer = fs.open("aborted", "w")
                if api.sync:
                    stack.enter_context(writer)
                else:
                    await stack.enter_async_context(writer)
                await api.call(writer.write, data="not sent")
                raise RuntimeError("body")
        assert writer.closed and write.call_count == 1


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
            async with AsyncExitStack() as stack:
                b = fs.batch(flush=True, if_revision="expected")
                if api.sync:
                    stack.enter_context(b)
                else:
                    await stack.enter_async_context(b)
                b.remove("/a")
                b.remove("/b")
        assert b.last_flush is None
        assert (error.value.code, error.value.op_index, error.value.applied_ops) == ("ENOSPC", 1, 1)
        with pytest.raises(DriveResponseError):
            await api.call(fs.stat, path="/broken")
        with pytest.raises(DriveResponseError):
            await api.call(fs.export)
    assert batch.call_count == 1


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
            fs.read_byte_stream("/a", start=4, end=2)
        with pytest.raises(DriveResponseError, match="cursor"):
            await api.call(fs.listdir)
    assert not write.called
    assert listing.call_count == 2


_component = st.text(alphabet=st.characters(exclude_characters="/\0"), min_size=1).filter(
    lambda s: s not in (".", "..")
)


@given(cwd=st.lists(_component), parts=st.lists(_component, min_size=1))
def test_drive_paths_are_rooted_and_cannot_escape(cwd: list[str], parts: list[str]) -> None:
    base = "/".join(cwd)
    relative = "//./".join(parts)
    absolute = "/" + "/".join(parts)
    assert resolve_path(relative, base) == "/" + "/".join(cwd + parts)
    assert resolve_path(absolute, base) == absolute
    with pytest.raises(ValueError):
        resolve_path(f"{relative}/../file", base)
    with pytest.raises(ValueError):
        resolve_path(relative, base + "\0")
